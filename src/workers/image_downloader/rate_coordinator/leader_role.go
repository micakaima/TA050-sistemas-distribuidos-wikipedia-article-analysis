package ratecoordinator

import (
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
)

// Conexion de una replica hacia el lider.
type replicaConn struct {
	id      uint32
	conn    net.Conn
	writeMu sync.Mutex
	acked   atomic.Uint64 // ultimo reporte de esta replica ya procesado
}

// Rol de lider: dueño de la pausa global. Atiende las conexiones de las replicas, procesa sus
// reportes y difunde la orden. Mientras se sincroniza (recien electo) avisa ready=false, y las
// replicas no descargan hasta que sepa la pausa mas larga que conoce el cluster.
type leaderRole struct {
	rc           *RateCoordinator
	stopCh       chan struct{}
	allConnected chan struct{}
	wg           sync.WaitGroup

	mu       sync.Mutex
	replicas map[uint32]*replicaConn
}

func newLeaderRole(rc *RateCoordinator) *leaderRole {
	return &leaderRole{
		rc:           rc,
		stopCh:       make(chan struct{}),
		allConnected: make(chan struct{}, 1),
		replicas:     map[uint32]*replicaConn{},
	}
}

func (r *leaderRole) Start() {
	rc := r.rc
	slog.Info("RL [LEADER] taking over", "node", rc.cfg.ID)

	rc.mu.Lock()
	rc.leader = r
	rc.confirmed = false
	rc.signalLocked()
	rc.mu.Unlock()

	// Toma lo que dejo el lider anterior en este nodo y lo propio de cuando era replica.
	if stored := rc.store.Load(); stored > 0 {
		rc.extendPause(stored, "disk")
	}
	rc.applyPendingAsLeader("pending-report")

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		r.syncAndKeepaliveLoop()
	}()
}

func (r *leaderRole) Stop() {
	slog.Info("RL [LEADER] stepping down", "node", r.rc.cfg.ID)
	close(r.stopCh)
	r.rc.mu.Lock()
	if r.rc.leader == r {
		r.rc.leader = nil
		r.rc.confirmed = false
		r.rc.signalLocked()
	}
	r.rc.mu.Unlock()
	r.closeReplicas()
	r.wg.Wait()
}

func (r *leaderRole) closeReplicas() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rep := range r.replicas {
		rep.conn.Close()
	}
}

// Espera la ventana de sincronizacion (o a que esten todas las replicas) para confirmarse, y
// mientras tanto reenvia periodicamente la orden vigente como señal de vida.
func (r *leaderRole) syncAndKeepaliveLoop() {
	rc := r.rc
	syncTimer := time.NewTimer(rc.cfg.SyncWindow)
	defer syncTimer.Stop()
	ticker := time.NewTicker(rc.cfg.HeartbeatInterval)
	defer ticker.Stop()

	confirmed := false
	confirm := func(reason string) {
		if confirmed {
			return
		}
		confirmed = true
		rc.mu.Lock()
		if rc.leader == r {
			rc.confirmed = true
			rc.signalLocked()
		}
		rc.mu.Unlock()
		slog.Info("RL [LEADER] confirmed", "node", rc.cfg.ID, "reason", reason, "pause_until_ms", rc.PauseUntil())
		r.broadcastPause()
	}
	if rc.cfg.PeerAmount <= 1 {
		confirm("single node")
	}

	for {
		select {
		case <-r.stopCh:
			return
		case <-rc.ctx.Done():
			return
		case <-syncTimer.C:
			confirm("sync window elapsed")
		case <-r.allConnected:
			confirm("all replicas connected")
		case <-ticker.C:
			r.broadcastPause()
		}
	}
}

func (r *leaderRole) register(rep *replicaConn) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case <-r.stopCh:
		return false
	default:
	}
	if old, ok := r.replicas[rep.id]; ok {
		old.conn.Close()
	}
	r.replicas[rep.id] = rep
	if len(r.replicas) >= r.rc.cfg.PeerAmount-1 {
		select {
		case r.allConnected <- struct{}{}:
		default:
		}
	}
	return true
}

func (r *leaderRole) unregister(rep *replicaConn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.replicas[rep.id] == rep {
		delete(r.replicas, rep.id)
	}
}

// Envia la orden vigente a una replica. Si no se puede escribir, la conexion se da por rota.
func (r *leaderRole) sendPause(rep *replicaConn) {
	r.rc.mu.Lock()
	until := r.rc.pauseUntil
	ready := r.rc.confirmed && r.rc.leader == r
	r.rc.mu.Unlock()

	rep.writeMu.Lock()
	defer rep.writeMu.Unlock()
	_ = rep.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err := external.WriteRLPause(rep.conn, until, rep.acked.Load(), ready); err != nil {
		slog.Debug("RL could not write pause to replica", "replica", rep.id, "err", err)
		rep.conn.Close()
	}
}

func (r *leaderRole) broadcastPause() {
	r.mu.Lock()
	targets := make([]*replicaConn, 0, len(r.replicas))
	for _, rep := range r.replicas {
		targets = append(targets, rep)
	}
	r.mu.Unlock()
	for _, rep := range targets {
		r.sendPause(rep)
	}
}

// Atiende a una replica: handshake y reportes. Si este nodo no es lider, cierra la conexion.
func (rc *RateCoordinator) serveReplica(conn net.Conn) {
	defer conn.Close()

	rc.mu.Lock()
	role := rc.leader
	rc.mu.Unlock()
	if role == nil {
		return
	}

	_ = conn.SetReadDeadline(time.Now().Add(helloTimeout))
	code, err := external.ReadMsgCode(conn)
	if err != nil || code != external.RLHello {
		return
	}
	nodeID, knownPauseUntil, err := external.ReadRLHello(conn)
	if err != nil {
		return
	}
	_ = conn.SetReadDeadline(time.Time{})

	rep := &replicaConn{id: nodeID, conn: conn}
	if !role.register(rep) {
		return
	}
	defer role.unregister(rep)
	slog.Info("RL [LEADER] replica connected", "replica", nodeID, "known_pause_ms", knownPauseUntil)

	// La replica puede conocer una pausa que este lider no (p. ej. el lider anterior cayo
	// antes de difundirla): se adopta y se informa a todos.
	if rc.extendPause(knownPauseUntil, fmt.Sprintf("hello-from-%d", nodeID)) {
		role.broadcastPause()
	} else {
		role.sendPause(rep)
	}

	for {
		code, err := external.ReadMsgCode(conn)
		if err != nil {
			slog.Debug("RL [LEADER] replica connection closed", "replica", nodeID, "err", err)
			return
		}
		if code != external.RLReport {
			slog.Warn("RL [LEADER] unexpected message from replica", "replica", nodeID, "code", code)
			return
		}
		_, reportID, retryMs, err := external.ReadRLReport(conn)
		if err != nil {
			return
		}
		retry := min(time.Duration(retryMs)*time.Millisecond, rc.cfg.MaxPause)
		rep.acked.Store(reportID)
		if rc.extendPause(nowMs()+retry.Milliseconds(), fmt.Sprintf("report-from-%d", nodeID)) {
			role.broadcastPause()
		} else {
			slog.Info("RL [LEADER] report did not extend the pause", "replica", nodeID)
			role.sendPause(rep) // igual se le responde: es el ack de su reporte
		}
	}
}
