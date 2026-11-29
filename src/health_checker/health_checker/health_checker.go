package election

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	registry "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/peer_registry"
)

const (
	CONNECTION_ATTEMPTS          = 5
	CONNECTION_ATTEMPTS_DELAY_MS = 1000
	ELECTION_TIMEOUT             = 3 * time.Second
	HEARTBEAT_INTERVAL           = 2 * time.Second
	HEARTBEAT_TIMEOUT            = 1 * time.Second
	MAX_MISSED_HEARTBEATS        = 3
	COORDINATOR_TIMEOUT          = 5 * time.Second
)

type NodeState int32

const (
	StateFollower NodeState = iota
	StateCandidate
	StateWaitingCoordinator
	StateLeader
)

type EventType int

const (
	ElectionRequestEv EventType = iota
	LeaderChangedEv
	WaitCoordinatorEv
)

type Event struct {
	eventType         EventType
	prevLeader        int32
	expectedNewLeader int32
}

type Role interface {
	Start()
	Stop()
}

type HealthCheckerConfig struct {
	Id                  int
	Retries             int
	MonitoredNodes      []string
	HealthCheckerPrefix string
	HealthCheckerAmount int
	ElectionPort        string
	HealthCheckPort     string
	HeartBeatPort       string
	InitialLeader       int
}

type HealthChecker struct {
	config             HealthCheckerConfig
	leaderId           atomic.Int32
	listener           net.Listener
	monitoredNodes     []string
	peerRegistry       *registry.PeerRegistry
	eventCh            chan Event
	done               chan struct{}
	mutex              sync.Mutex
	wg                 sync.WaitGroup
	running            atomic.Bool
	heartbeatSender    *HeartbeatSender
	heartbeatResponder *HeartbeatResponder
}

func NewHealthChecker(config HealthCheckerConfig) (*HealthChecker, error) {
	host := fmt.Sprintf("%s_%d", config.HealthCheckerPrefix, config.Id)
	listener, err := net.Listen("tcp", host+":"+config.ElectionPort)
	if err != nil {
		return nil, err
	}

	manager := &HealthChecker{
		config:         config,
		listener:       listener,
		monitoredNodes: config.MonitoredNodes,
		peerRegistry:   registry.NewPeerRegistry(),
		eventCh:        make(chan Event),
		done:           make(chan struct{}),
		mutex:          sync.Mutex{},
	}
	manager.leaderId.Store(-1)
	manager.running.Store(true)
	manager.heartbeatSender = nil
	manager.heartbeatResponder = nil
	return manager, nil
}

func (m *HealthChecker) Start() error {
	defer m.listener.Close()
	done := make(chan struct{})
	m.handleSignals(done)
	defer close(done)

	utils.SpawnWithWG(&m.wg, m.acceptPeerConnections)
	for i := range m.config.HealthCheckerAmount {
		if i == m.config.Id {
			continue
		}
		conn, err := m.connectToPeer(i, CONNECTION_ATTEMPTS)
		if err != nil {
			m.handleShutdown()
			return err
		}
		m.peerRegistry.AddOutgoingTCPConn(i, conn)
	}

	m.run()
	m.handleShutdown()
	return nil
}

func (checker *HealthChecker) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("SIGTERM signal received")
			checker.running.Store(false)
			close(checker.done)
			checker.listener.Close()
		case <-done:
			return
		}
	}()
}

func (m *HealthChecker) handleShutdown() {
	if m.heartbeatResponder != nil {
		m.heartbeatResponder.Stop()
	}
	if m.heartbeatSender != nil {
		m.heartbeatSender.Stop()
	}
	m.peerRegistry.ClearRegistry()
	m.wg.Wait()
}

func (m *HealthChecker) run() {
	var currentRole Role = NewWaitingCoordinatorRole(m, -1, -1)
	currentRole.Start()
	defer func() {
		if currentRole != nil {
			currentRole.Stop()
		}
	}()
	for m.running.Load() {
		select {
		case ev := <-m.eventCh:
			currentRole = m.handleEvent(ev, currentRole)
		case <-m.done:
			return
		}
	}
}

func (m *HealthChecker) handleEvent(ev Event, currentRole Role) Role {
	switch ev.eventType {
	case ElectionRequestEv:
		return m.handleElectionRequestEv(currentRole)
	case WaitCoordinatorEv:
		return m.handleWaitCoordinatorEv(currentRole, ev)
	case LeaderChangedEv:
		return m.handleLeaderChangedEv(currentRole)
	}
	return currentRole
}

func (m *HealthChecker) handleElectionRequestEv(currentRole Role) Role {
	if _, isCandidate := currentRole.(*CandidateRole); isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewCandidateRole(m)
	currentRole.Start()
	return currentRole
}

func (m *HealthChecker) handleWaitCoordinatorEv(currentRole Role, ev Event) Role {
	if _, isCandidate := currentRole.(*CandidateRole); !isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewWaitingCoordinatorRole(m, ev.prevLeader, ev.expectedNewLeader)
	currentRole.Start()
	return currentRole
}

func (m *HealthChecker) handleLeaderChangedEv(currentRole Role) Role {
	currentRole.Stop()
	newLeader := m.leaderId.Load()
	if int(newLeader) == m.config.Id {
		currentRole = NewLeaderRole(m)
	} else {
		currentRole = NewFollowerRole(m, newLeader)
	}
	currentRole.Start()
	return currentRole
}

func (m *HealthChecker) listenPeerMsgs(conn net.Conn) {
	defer m.closeIncomingConn(conn)
	for m.running.Load() {
		msgType, err := external.ReadMsgCode(conn)
		if err != nil {
			slog.Debug("While reading message type", "err", err)
			return
		}
		if msgType == external.Election {
			m.handleIncomingElection(conn)
		}
		if msgType == external.Coordinator {
			m.handleIncomingCoordinator(conn)
		}
	}
}

func (m *HealthChecker) handleIncomingElection(conn net.Conn) {
	candidateId, err := external.ReadElection(conn)
	if err != nil {
		slog.Debug("While reading election message", "err", err)
		return
	}
	if uint32(m.config.Id) > candidateId {
		if err := external.WriteAck(conn); err != nil {
			slog.Debug("While writing Election Ack message", "err", err)
			return
		}
		slog.Info(fmt.Sprintf("Responded Ack for Election Msg from: ID=%d", candidateId))
		if m.leaderId.Load() == int32(m.config.Id) {
			connToNotify, ok := m.peerRegistry.GetOutgoingTCPConn(int(candidateId))
			if !ok {
				return
			}
			if err := m.writeCoordinatorWithReconnect(connToNotify, int(candidateId)); err != nil {
				slog.Debug("While writing Coordinator message", "err", err)
			}
			return
		}
		m.requestElection()
	}
}

func (m *HealthChecker) handleIncomingCoordinator(conn net.Conn) {
	newLeader, err := external.ReadCoordinator(conn)
	if err != nil {
		slog.Debug("While reading Election message", "err", err)
		return
	}
	slog.Info(fmt.Sprintf("Received Coordinator Message. New leader: %d", newLeader))
	m.signalNewLeader(int32(newLeader))
}

func (m *HealthChecker) writeCoordinatorWithReconnect(conn net.Conn, candidate int) error {
	err := external.WriteCoordinator(conn, uint32(m.config.Id))
	if err == nil {
		return nil
	}
	slog.Debug("While writing Coordinator message", "candidate", candidate, "err", err)
	if !m.running.Load() {
		return nil
	}

	newConn, err := m.tryReconnectToPeer(candidate)
	if err != nil {
		slog.Debug("Could not reconnect to candidate", "candidate", candidate, "err", err)
		return err
	}
	if err := external.WriteCoordinator(newConn, uint32(m.config.Id)); err != nil {
		slog.Debug("While writing Coordinator message after reconnect", "candidate", candidate, "err", err)
		return err
	}
	return nil
}

func (m *HealthChecker) broadcastCoordinator() {
	connsToNotify := m.peerRegistry.GetAllOutgoingTCPConns()
	for id, peerConn := range connsToNotify {
		if err := m.writeCoordinatorWithReconnect(peerConn, id); err != nil {
			slog.Debug("Could not reach peer for Coordinator Message", "err", err)
		}
		slog.Info(fmt.Sprintf("Sent Coordinator Message to: ID=%d", id))
	}
}

func (m *HealthChecker) requestElection() {
	m.emitEvent(Event{eventType: ElectionRequestEv})
}

func (m *HealthChecker) signalNewLeader(id int32) {
	m.leaderId.Store(id)
	m.emitEvent(Event{eventType: LeaderChangedEv})
}

func (m *HealthChecker) emitEvent(ev Event) {
	if !m.running.Load() {
		return
	}
	select {
	case m.eventCh <- ev:
	case <-m.done:
	}
}
