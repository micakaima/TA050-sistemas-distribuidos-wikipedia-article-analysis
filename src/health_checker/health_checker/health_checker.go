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

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	registry "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/peer_registry"
)

const (
	CONNECTION_ATTEMPTS          = 5
	CONNECTION_ATTEMPTS_DELAY_MS = 1000
	ELECTION_TIMEOUT             = 3 * time.Second
	HEARTBEAT_INTERVAL           = 2 * time.Second
	HEARTBEAT_TIMEOUT            = 800 * time.Millisecond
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
)

type Event struct {
	eventType EventType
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
	config               HealthCheckerConfig
	leaderId             atomic.Int32
	state                atomic.Int32
	listener             net.Listener
	monitoredNodes       []string
	peerRegistry         *registry.PeerRegistry
	eventCh              chan Event
	nodeDeadCh           chan string
	leaderAliveUpdateCh  chan struct{}
	coordinatorArrivedCh chan struct{}
	roleDone             chan struct{}
	cancelElection       chan struct{}
	done                 chan struct{}
	mutex                sync.Mutex
	wg                   sync.WaitGroup
	running              atomic.Bool
	electionInProgress   atomic.Bool
	heartbeatSender      *HeartbeatSender
	heartbeatResponder   *HeartbeatResponder
}

func NewHealthChecker(config HealthCheckerConfig) (*HealthChecker, error) {
	host := fmt.Sprintf("%s_%d", config.HealthCheckerPrefix, config.Id)
	listener, err := net.Listen("tcp", host+":"+config.ElectionPort)
	if err != nil {
		return nil, err
	}

	manager := &HealthChecker{
		config:               config,
		listener:             listener,
		monitoredNodes:       config.MonitoredNodes,
		peerRegistry:         registry.NewPeerRegistry(),
		eventCh:              make(chan Event),
		nodeDeadCh:           make(chan string, 1),
		leaderAliveUpdateCh:  make(chan struct{}, 1),
		coordinatorArrivedCh: make(chan struct{}, 1),
		cancelElection:       make(chan struct{}, 1),
		done:                 make(chan struct{}),
		mutex:                sync.Mutex{},
	}
	manager.leaderId.Store(-1)
	manager.state.Store(int32(StateWaitingCoordinator))
	manager.running.Store(true)
	manager.electionInProgress.Store(false)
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
	utils.SpawnWithWG(&m.wg, m.waitInitialLeader)
	roleStopCh, err := m.startRoleLoop(NodeState(m.state.Load()))
	if err != nil {
		slog.Debug("While starting role loop", "err", err)
		return
	}
	defer func() {
		close(roleStopCh)
	}()

	for m.running.Load() {
		select {
		case event := <-m.eventCh:
			roleStopCh, err = m.handleEvent(event, roleStopCh)
			if err != nil {
				slog.Debug("While handling event")
				return
			}
		case <-m.done:
			return
		}
	}
}

func (m *HealthChecker) waitInitialLeader() {
	if m.leaderId.Load() != -1 {
		return
	}

	timeout := randomElectionIdleTime()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for m.running.Load() {
		select {
		case <-m.coordinatorArrivedCh:
			return
		case <-timer.C:
			if m.leaderId.Load() == -1 {
				slog.Info("Initial leader wait timed out; requesting election")
				m.requestElection()
			}
			return
		case <-m.done:
			return
		}
	}
}

func (m *HealthChecker) restartRoleLoop(prevStopCh chan struct{}, state NodeState) (chan struct{}, error) {
	if prevStopCh != nil {
		close(prevStopCh)
	}
	if m.roleDone != nil {
		<-m.roleDone
	}
	return m.startRoleLoop(state)
}

func (m *HealthChecker) startRoleLoop(state NodeState) (chan struct{}, error) {
	stopCh := make(chan struct{})
	m.roleDone = make(chan struct{})
	switch state {
	case StateLeader:
		utils.SpawnWithWG(&m.wg, func() {
			defer close(m.roleDone)
			m.heartbeatLoop(stopCh)
		})
	case StateFollower:
		utils.SpawnWithWG(&m.wg, func() {
			defer close(m.roleDone)
			m.monitoringLoop(stopCh)
		})
	default:
		close(m.roleDone)
	}
	return stopCh, nil
}

func (m *HealthChecker) handleEvent(ev Event, roleStopCh chan struct{}) (chan struct{}, error) {
	switch ev.eventType {
	case ElectionRequestEv:
		m.handleElectionRequest()
		return m.restartRoleLoop(roleStopCh, NodeState(m.state.Load()))
	case LeaderChangedEv:
		m.handleNewLeader()
		return m.restartRoleLoop(roleStopCh, NodeState(m.state.Load()))
	}
	return roleStopCh, nil
}

func (m *HealthChecker) handleNewLeader() {
	m.electionInProgress.Store(false)
	if m.config.Id == int(m.leaderId.Load()) {
		slog.Info("Detected New Leader. I am that Leader")
		m.state.Store(int32(StateLeader))
	} else {
		slog.Info("Detected New Leader. I am a Follower")
		m.state.Store(int32(StateFollower))
	}
}

func (m *HealthChecker) requestElection() {
	m.emitEvent(Event{eventType: ElectionRequestEv})
}

func (m *HealthChecker) signalNewLeader(id int32) {
	m.leaderId.Store(id)
	m.emitEvent(Event{eventType: LeaderChangedEv})
}

func (m *HealthChecker) signalLeaderAlive() {
	select {
	case m.leaderAliveUpdateCh <- struct{}{}:
	case <-m.done:
	default:
	}
}

func (m *HealthChecker) signalNodeDead(nodeName string) {
	select {
	case m.nodeDeadCh <- nodeName:
	case <-m.done:
	default:
	}
}

func (m *HealthChecker) signalCoordinatorArrived() {
	select {
	case m.coordinatorArrivedCh <- struct{}{}:
	case <-m.done:
	default:
	}
}

func (m *HealthChecker) signalCancelElection() {
	select {
	case m.cancelElection <- struct{}{}:
	case <-m.done:
	default:
	}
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

func resetTimer(timer *time.Timer, newDuration time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(newDuration)
}
