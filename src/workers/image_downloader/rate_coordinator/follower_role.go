package ratecoordinator

import (
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

// Rol de replica: mantiene una conexion TCP con el lider, adopta las pausas que este ordena y
// le reporta los rate limits que detecta. Sin conexion con un lider listo, no hay descargas
// (fail-closed); si el lider no da señales, pide una eleccion al Bully.
type followerRole struct {
	rc       *RateCoordinator
	leaderID int32
	stopCh   chan struct{}
	wg       sync.WaitGroup

	connMu sync.Mutex
	conn   net.Conn
}

func newFollowerRole(rc *RateCoordinator, leaderID int32) *followerRole {
	return &followerRole{rc: rc, leaderID: leaderID, stopCh: make(chan struct{})}
}

func (r *followerRole) Start() {
	slog.Info("RL [FOLLOWER] following leader", "node", r.rc.cfg.ID, "leader", r.leaderID)
	r.rc.setConfirmed(false)
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		r.connectLoop()
	}()
}

func (r *followerRole) Stop() {
	close(r.stopCh)
	r.connMu.Lock()
	if r.conn != nil {
		r.conn.Close()
	}
	r.connMu.Unlock()
	r.wg.Wait()
	r.rc.setConfirmed(false)
}

func (r *followerRole) isStopped() bool {
	select {
	case <-r.stopCh:
		return true
	case <-r.rc.ctx.Done():
		return true
	default:
		return false
	}
}

// Espera delay o hasta que el rol se detenga. Devuelve false si se detuvo.
func (r *followerRole) sleep(delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-r.stopCh:
		return false
	case <-r.rc.ctx.Done():
		return false
	}
}

func (r *followerRole) connectLoop() {
	rc := r.rc
	var lastHeard atomic.Int64
	lastHeard.Store(time.Now().UnixNano())

	for !r.isStopped() {
		conn, err := net.DialTimeout("tcp", rc.rateAddr(int(r.leaderID)), dialTimeout)
		if err == nil {
			r.connMu.Lock()
			if r.isStopped() {
				r.connMu.Unlock()
				conn.Close()
				return
			}
			r.conn = conn
			r.connMu.Unlock()

			r.session(conn, &lastHeard)
			conn.Close()
			rc.setConfirmed(false)
		}
		r.electIfLeaderSilent(&lastHeard)
		if !r.sleep(reconnectDelay) {
			return
		}
	}
}

func (r *followerRole) electIfLeaderSilent(lastHeard *atomic.Int64) {
	silent := time.Since(time.Unix(0, lastHeard.Load()))
	if silent < r.rc.cfg.LeaderTimeout || r.isStopped() {
		return
	}
	slog.Info("RL [FOLLOWER] leader unresponsive; requesting election", "node", r.rc.cfg.ID, "leader", r.leaderID, "silent_for", silent)
	lastHeard.Store(time.Now().UnixNano())
	r.rc.bully.RequestElection()
}

// Una conexion con el lider: handshake, lectura de ordenes y envio de reportes.
func (r *followerRole) session(conn net.Conn, lastHeard *atomic.Int64) {
	rc := r.rc
	if err := external.WriteRLHello(conn, uint32(rc.cfg.ID), rc.PauseUntil()); err != nil {
		return
	}
	if err := r.sendPendingReport(conn); err != nil {
		return
	}

	readErr := make(chan error, 1)
	rc.spawn(func() { readErr <- r.readLoop(conn, lastHeard) })

	for {
		select {
		case <-r.stopCh:
			conn.Close()
			<-readErr
			return
		case <-rc.ctx.Done():
			conn.Close()
			<-readErr
			return
		case err := <-readErr:
			// lastHeard no avanza si el lider calla: electIfLeaderSilent decide si hay eleccion.
			if utils.IsTimeout(err) {
				slog.Info("RL [FOLLOWER] no news from leader", "node", rc.cfg.ID, "leader", r.leaderID)
			}
			return
		case <-rc.reportCh:
			if err := r.sendPendingReport(conn); err != nil {
				conn.Close()
				<-readErr
				return
			}
		}
	}
}

func (r *followerRole) sendPendingReport(conn net.Conn) error {
	rc := r.rc
	rc.mu.Lock()
	var p pendingReport
	has := rc.pending != nil
	if has {
		p = *rc.pending
	}
	rc.mu.Unlock()
	if !has {
		return nil
	}
	_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return external.WriteRLReport(conn, uint32(rc.cfg.ID), p.id, p.retryMs)
}

func (r *followerRole) readLoop(conn net.Conn, lastHeard *atomic.Int64) error {
	rc := r.rc
	for {
		_ = conn.SetReadDeadline(time.Now().Add(rc.cfg.LeaderTimeout))
		code, err := external.ReadMsgCode(conn)
		if err != nil {
			return err
		}
		if code != external.RLPause {
			slog.Warn("RL [FOLLOWER] unexpected message from leader", "code", code)
			return errUnexpectedMessage
		}
		untilMs, acked, ready, err := external.ReadRLPause(conn)
		if err != nil {
			return err
		}
		lastHeard.Store(time.Now().UnixNano())
		r.onPause(untilMs, acked, ready)
	}
}

// Adopta la orden del lider.
func (r *followerRole) onPause(untilMs int64, acked uint64, ready bool) {
	rc := r.rc
	rc.extendPause(untilMs, "leader-order")

	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.ackedReport = max(rc.ackedReport, acked)
	if rc.pending != nil && rc.ackedReport >= rc.pending.id {
		rc.pending = nil
	}
	rc.confirmed = ready
	rc.signalLocked()
}
