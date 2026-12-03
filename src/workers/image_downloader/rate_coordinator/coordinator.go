// Package ratecoordinator coordina entre los image_downloaders la pausa por rate limit de la
// API. El líder (Bully) fija cuánto esperar y el resto le reporta los 429 y respeta su orden.
// Se puede hacer una request solo si:
//
//	hay líder confirmado && now >= pause_until
package ratecoordinator

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	leaderelection "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/leader_election"
)

const (
	dialTimeout    = 2 * time.Second
	helloTimeout   = 3 * time.Second
	writeTimeout   = 2 * time.Second
	reconnectDelay = 200 * time.Millisecond
)

type Config struct {
	ID                        int
	PeerPrefix                string // los nodos se llaman <PeerPrefix>_<id>
	PeerAmount                int
	ElectionPort              string
	RatePort                  string
	ConnectionAttempts        int
	ConnectionAttemptsDelayMs int
	ElectionTimeoutSec        int
	CoordinatorTimeoutSec     int
	InitialWaitTimeSec        int
	HeartbeatInterval         time.Duration
	LeaderTimeout             time.Duration
	SyncWindow                time.Duration
	// Tope de una pausa: evita superar el consumer_timeout de RabbitMQ con mensajes sin ack.
	MaxPause time.Duration
	StateDir string
	Fsync    bool

	ElectionAddr       func(id int) string
	RateAddr           func(id int) string
	ElectionListenAddr string
	RateListenAddr     string
}

type pendingReport struct {
	id      uint64
	retryMs uint32
}

type RateCoordinator struct {
	cfg          Config
	store        *PauseStore
	bully        *leaderelection.BullyManager
	rateListener net.Listener

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu           sync.Mutex
	changed      chan struct{} // se cierra y renueva ante cada cambio de estado
	pauseUntil   int64         // Unix ms
	confirmed    bool          // hay lider confirmado (o este nodo lo es y ya se sincronizo)
	leader       *leaderRole   // no nil mientras este nodo es lider
	nextReportID uint64
	ackedReport  uint64
	pending      *pendingReport
	reportCh     chan struct{} // despierta a la sesion de la replica para enviar el reporte
}

func New(cfg Config) (*RateCoordinator, error) {
	rateListenAddr := cfg.RateListenAddr
	if rateListenAddr == "" {
		rateListenAddr = ":" + cfg.RatePort
	}
	listener, err := net.Listen("tcp", rateListenAddr)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	rc := &RateCoordinator{
		cfg:          cfg,
		store:        NewPauseStore(cfg.StateDir, cfg.Fsync),
		rateListener: listener,
		ctx:          ctx,
		cancel:       cancel,
		changed:      make(chan struct{}),
		reportCh:     make(chan struct{}, 1),
	}
	rc.pauseUntil = rc.store.Load()
	if rc.pauseUntil > nowMs() {
		slog.Info("RL recovered pause from disk", "until", time.UnixMilli(rc.pauseUntil).Format(time.RFC3339Nano))
	}

	bully, err := leaderelection.NewBullyManager(leaderelection.BullyConfig{
		Id:                        cfg.ID,
		NodePrefix:                cfg.PeerPrefix,
		NodeAmount:                cfg.PeerAmount,
		ElectionPort:              cfg.ElectionPort,
		ConnectionAttempts:        cfg.ConnectionAttempts,
		ConnectionAttemptsDelayMs: cfg.ConnectionAttemptsDelayMs,
		ElectionTimeoutSec:        cfg.ElectionTimeoutSec,
		CoordinatorTimeoutSec:     cfg.CoordinatorTimeoutSec,
		InitialWaitSec:            cfg.InitialWaitTimeSec,
	}, leaderelection.Hooks{
		NewLeaderRole: func(*leaderelection.BullyManager) leaderelection.Role {
			return newLeaderRole(rc)
		},
		NewFollowerRole: func(_ *leaderelection.BullyManager, leaderID int32) leaderelection.Role {
			return newFollowerRole(rc, leaderID)
		},
	})
	if err != nil {
		listener.Close()
		cancel()
		return nil, err
	}
	rc.bully = bully
	return rc, nil
}

func (rc *RateCoordinator) Start() {
	rc.spawn(rc.acceptLoop)
	rc.spawn(func() {
		if err := rc.bully.Start(); err != nil {
			slog.Error("RL leader election stopped with error", "err", err)
		}
	})
}

func (rc *RateCoordinator) Stop() {
	rc.cancel()
	rc.bully.Stop()
	rc.rateListener.Close()
	rc.mu.Lock()
	leader := rc.leader
	rc.mu.Unlock()
	if leader != nil {
		leader.closeReplicas()
	}
	rc.wg.Wait()
}

func (rc *RateCoordinator) spawn(fn func()) {
	rc.wg.Add(1)
	go func() {
		defer rc.wg.Done()
		fn()
	}()
}

func nowMs() int64 { return time.Now().UnixMilli() }

func stopTimer(t *time.Timer) {
	if t != nil {
		t.Stop()
	}
}

func (rc *RateCoordinator) signalLocked() {
	close(rc.changed)
	rc.changed = make(chan struct{})
}

func (rc *RateCoordinator) setConfirmed(confirmed bool) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.confirmed == confirmed {
		return
	}
	rc.confirmed = confirmed
	rc.signalLocked()
}

// extendPause persiste untilMs antes de hacerlo visible. Nunca acorta la pausa, así que un
// mensaje viejo o duplicado es inofensivo.
func (rc *RateCoordinator) extendPause(untilMs int64, source string) bool {
	rc.mu.Lock()
	if untilMs <= rc.pauseUntil {
		rc.mu.Unlock()
		return false
	}
	if err := rc.store.Save(untilMs); err != nil {
		slog.Error("RL could not persist pause", "err", err)
	}
	rc.pauseUntil = untilMs
	isLeader := rc.leader != nil
	rc.signalLocked()
	rc.mu.Unlock()

	msg := "RL pause adopted"
	if isLeader {
		msg = "RL pause set"
	}
	slog.Info(msg, "node", rc.cfg.ID, "at_ms", nowMs(), "until_ms", untilMs, "until", time.UnixMilli(untilMs).Format(time.RFC3339Nano), "source", source)
	return true
}

func (rc *RateCoordinator) WaitAllowed(ctx context.Context) error {
	for {
		rc.mu.Lock()
		confirmed := rc.confirmed
		until := rc.pauseUntil
		changed := rc.changed
		rc.mu.Unlock()

		now := nowMs()
		var timer <-chan time.Time
		var pauseTimer *time.Timer
		if confirmed {
			if now >= until {
				slog.Debug("RL request allowed", "node", rc.cfg.ID, "t_ms", now)
				return nil
			}
			pauseTimer = time.NewTimer(time.Duration(until-now) * time.Millisecond)
			timer = pauseTimer.C
		}
		select {
		case <-ctx.Done():
			stopTimer(pauseTimer)
			return ctx.Err()
		case <-rc.ctx.Done():
			stopTimer(pauseTimer)
			return rc.ctx.Err()
		case <-changed:
		case <-timer:
		}
		stopTimer(pauseTimer)
	}
}

func (rc *RateCoordinator) Paused() bool {
	rc.mu.Lock()
	confirmed := rc.confirmed
	until := rc.pauseUntil
	rc.mu.Unlock()
	return !confirmed || nowMs() < until
}

func (rc *RateCoordinator) CoolingDown() bool {
	rc.mu.Lock()
	confirmed := rc.confirmed
	until := rc.pauseUntil
	rc.mu.Unlock()
	return confirmed && nowMs() < until
}

// ReportRateLimited no arma una espera propia: tras volver, WaitAllowed aplica la pausa del líder.
func (rc *RateCoordinator) ReportRateLimited(ctx context.Context, retryAfter time.Duration) error {
	retryAfter = min(retryAfter, rc.cfg.MaxPause)
	retryMs := uint32(max(retryAfter, 0).Milliseconds())

	rc.mu.Lock()
	rc.nextReportID++
	id := rc.nextReportID
	if rc.pending != nil {
		rc.pending.id = id
		rc.pending.retryMs = max(rc.pending.retryMs, retryMs)
	} else {
		rc.pending = &pendingReport{id: id, retryMs: retryMs}
	}
	isLeader := rc.leader != nil
	rc.mu.Unlock()

	slog.Warn("RL rate limited by API", "node", rc.cfg.ID, "retry_after", retryAfter, "leader", isLeader)
	if isLeader {
		rc.applyPendingAsLeader("local-report")
	} else {
		select {
		case rc.reportCh <- struct{}{}:
		default:
		}
	}

	for {
		rc.mu.Lock()
		done := rc.ackedReport >= id
		changed := rc.changed
		rc.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-rc.ctx.Done():
			return rc.ctx.Err()
		case <-changed:
		}
	}
}

func (rc *RateCoordinator) applyPendingAsLeader(source string) {
	rc.mu.Lock()
	p := rc.pending
	leader := rc.leader
	rc.mu.Unlock()
	if p == nil || leader == nil {
		return
	}
	rc.extendPause(nowMs()+int64(p.retryMs), source)

	rc.mu.Lock()
	if rc.pending != nil && rc.pending.id == p.id {
		rc.pending = nil
	}
	rc.ackedReport = max(rc.ackedReport, p.id)
	rc.signalLocked()
	rc.mu.Unlock()
	leader.broadcastPause()
}

func (rc *RateCoordinator) PauseUntil() int64 {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.pauseUntil
}

func (rc *RateCoordinator) IsLeader() bool {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.leader != nil
}

func (rc *RateCoordinator) Confirmed() bool {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.confirmed
}

func (rc *RateCoordinator) rateAddr(id int) string {
	if rc.cfg.RateAddr != nil {
		return rc.cfg.RateAddr(id)
	}
	return fmt.Sprintf("%s_%d:%s", rc.cfg.PeerPrefix, id, rc.cfg.RatePort)
}

func (rc *RateCoordinator) acceptLoop() {
	for {
		conn, err := rc.rateListener.Accept()
		if err != nil {
			if rc.ctx.Err() != nil {
				return
			}
			slog.Error("RL error accepting replica connection", "err", err)
			time.Sleep(reconnectDelay)
			continue
		}
		rc.spawn(func() { rc.serveReplica(conn) })
	}
}
