package election

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	r "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/peer_registry"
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
	Id                        int
	MonitoredNodes            []string
	HealthCheckerPrefix       string
	HealthCheckerAmount       int
	ConnectionAttempts        int
	ConnectionAttemptsDelayMs int
	ElectionPort              string
	ElectionTimeoutSec        int
	HeartBeatPort             string
	HeartbeatIntervalSec      int
	HeartbeatTimeoutMs        int
	MaxMissedHeartbeats       int
	CoordinatorTimeout        int
	BaseLeaderDeadTimeout     int
	InitialWaitTime           int
	MonitorServiceNodes       bool
	ShowHeartbeatLogs         bool
}

// Nodo Health Checker: Se encarga de monitorear a los demas nodos del sistema, levantandolos
// si se caen. Existe un cluster de nodos HealthChecker, que internamente implementa el
// algoritmo de Bully para elegir al lider encargado de realizar el monitoreo principal.
//   - El nodo lider envia Heartbeats a los nodos monitoreados, esperando acks como respuesta.
//   - Los nodos follower / peer detectan cuando se cae el nodo lider, y en tal caso se dispara
//     una eleccion.
//
// El envio y recepcion de Heartbeats se hace a traves de conexiones UDP, mientras que el
// algoritmo de Bully se da a traves de conexiones TCP entre los nodos del cluster.
type HealthChecker struct {
	config         HealthCheckerConfig
	leaderId       atomic.Int32
	listener       net.Listener
	monitoredNodes []string
	peerRegistry   *r.PeerRegistry
	eventCh        chan Event
	done           chan struct{}
	mutex          sync.Mutex
	wg             sync.WaitGroup
	running        atomic.Bool
}

func NewHealthChecker(config HealthCheckerConfig) (*HealthChecker, error) {
	host := fmt.Sprintf("%s_%d", config.HealthCheckerPrefix, config.Id)
	listener, err := net.Listen("tcp", host+":"+config.ElectionPort)
	if err != nil {
		return nil, err
	}

	checker := &HealthChecker{
		config:         config,
		listener:       listener,
		monitoredNodes: config.MonitoredNodes,
		peerRegistry:   r.NewPeerRegistry(),
		eventCh:        make(chan Event),
		done:           make(chan struct{}),
		mutex:          sync.Mutex{},
	}
	checker.leaderId.Store(-1)
	checker.running.Store(true)
	return checker, nil
}

func (hc *HealthChecker) Start() error {
	defer hc.listener.Close()
	done := make(chan struct{})
	hc.handleSignals(done)
	defer close(done)

	utils.SpawnWithWG(&hc.wg, hc.acceptPeerConnections)
	for i := range hc.config.HealthCheckerAmount {
		if i == hc.config.Id {
			continue
		}
		link, accepted, err := hc.connectToPeer(i, hc.config.ConnectionAttempts)
		if err != nil {
			hc.handleShutdown()
			return err
		}
		if accepted {
			utils.SpawnWithWG(&hc.wg, func() {
				hc.listenPeer(link)
			})
		}
	}

	hc.run()
	hc.handleShutdown()
	return nil
}

func (hc *HealthChecker) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("SIGTERM signal received")
			hc.running.Store(false)
			close(hc.done)
			hc.listener.Close()
		case <-done:
			return
		}
	}()
}

func (hc *HealthChecker) handleShutdown() {
	hc.peerRegistry.ClearRegistry()
	hc.wg.Wait()
}

// El nodo Health Checker empieza asumiendo el rol de WaitingCoordinator.
// Esto ayuda a que, en caso de ser un nodo caido, se le pueda notificar del lider actual,
// y si no recibe ningun mensaje Coordinator en ese intervalo, lanza una eleccion.
// Tambien ayuda a que se levanten los demas nodos del sistema antes de empezar los Heartbeat.
func (hc *HealthChecker) run() {
	var currentRole Role = NewWaitingCoordinatorRole(hc, -1, -1)
	currentRole.Start()
	defer func() {
		if currentRole != nil {
			currentRole.Stop()
		}
	}()
	for hc.running.Load() {
		select {
		case ev := <-hc.eventCh:
			currentRole = hc.handleEvent(ev, currentRole)
		case <-hc.done:
			return
		}
	}
}

func (hc *HealthChecker) handleEvent(ev Event, currentRole Role) Role {
	switch ev.eventType {
	case ElectionRequestEv:
		return hc.handleElectionRequestEv(currentRole)
	case WaitCoordinatorEv:
		return hc.handleWaitCoordinatorEv(currentRole, ev)
	case LeaderChangedEv:
		return hc.handleLeaderChangedEv(currentRole)
	}
	return currentRole
}

// Procesa una peticion para iniciar una eleccion.
// Solo comienza la eleccion si el nodo no es candidato para otra eleccion.
func (hc *HealthChecker) handleElectionRequestEv(currentRole Role) Role {
	if _, isCandidate := currentRole.(*CandidateRole); isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewCandidateRole(hc)
	currentRole.Start()
	return currentRole
}

// Procesa una peticion para esperar a un Coordinator inminente a llegar.
// Solo espera al Coordinator si el nodo forma parte de una eleccion actualmente.
func (hc *HealthChecker) handleWaitCoordinatorEv(currentRole Role, ev Event) Role {
	if _, isCandidate := currentRole.(*CandidateRole); !isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewWaitingCoordinatorRole(hc, ev.prevLeader, ev.expectedNewLeader)
	currentRole.Start()
	return currentRole
}

// Procesa un evento de cambio de lider, asumiendo el nuevo rol correspondiente.
func (hc *HealthChecker) handleLeaderChangedEv(currentRole Role) Role {
	currentRole.Stop()
	newLeader := hc.leaderId.Load()
	if int(newLeader) == hc.config.Id {
		currentRole = NewLeaderRole(hc)
	} else {
		currentRole = NewFollowerRole(hc, newLeader)
	}
	currentRole.Start()
	return currentRole
}

func (hc *HealthChecker) listenPeer(link *r.PeerLink) {
	defer hc.peerRegistry.RemovePeer(link.PeerId, link)

	for hc.running.Load() {
		msgType, err := external.ReadMsgCode(link.Conn)
		if err != nil {
			slog.Debug("While reading message type", "err", err)
			return
		}
		switch msgType {
		case external.Ack:
			link.NotifyAck()
		case external.Election:
			hc.handleIncomingElection(link)
		case external.Coordinator:
			hc.handleIncomingCoordinator(link)
		}
	}
}

// Ante la llegada de un mensaje de Election:
//   - Si el ID del nodo es mayor al ID propuesto del candidato, responde con Ack.
//   - Si por encima de lo anterior, el nodo es el lider actual, envia un Coordinator con su
//     propio ID al emisor original.
func (hc *HealthChecker) handleIncomingElection(link *r.PeerLink) {
	candidateId, err := external.ReadElection(link.Conn)
	if err != nil {
		slog.Debug("While reading election message", "err", err)
		return
	}
	if uint32(hc.config.Id) > candidateId {
		if err := hc.sendAckTo(link.PeerId); err != nil {
			slog.Debug("While writing Election Ack message", "err", err)
			return
		}
		slog.Info(fmt.Sprintf("Responded Ack for Election Msg from: ID=%d", candidateId))
		if hc.leaderId.Load() == int32(hc.config.Id) {
			if err := hc.sendCoordinatorTo(link.PeerId); err != nil {
				slog.Debug("While writing Coordinator message", "err", err)
			}
			return
		}
		hc.requestElection()
	}
}

// Ante la llegada de un mensaje Coordinator, se señaliza el evento de nuevo lider.
func (hc *HealthChecker) handleIncomingCoordinator(link *r.PeerLink) {
	newLeader, err := external.ReadCoordinator(link.Conn)
	if err != nil {
		slog.Debug("While reading Coordinator message", "err", err)
		return
	}
	slog.Info(fmt.Sprintf("Received Coordinator Message. New leader: %d", newLeader))
	hc.signalNewLeader(int32(newLeader))
}

func (hc *HealthChecker) sendElectionTo(peerId int) error {
	return hc.doWithReconnect(peerId, func(link *r.PeerLink) error {
		return link.WriteMsg(func(c net.Conn) error {
			return external.WriteElection(c, uint32(hc.config.Id))
		})
	})
}

func (hc *HealthChecker) sendCoordinatorTo(peerId int) error {
	return hc.doWithReconnect(peerId, func(link *r.PeerLink) error {
		return link.WriteMsg(func(c net.Conn) error {
			return external.WriteCoordinator(c, uint32(hc.config.Id))
		})
	})
}

func (hc *HealthChecker) sendAckTo(peerId int) error {
	return hc.doWithReconnect(peerId, func(link *r.PeerLink) error {
		return link.WriteMsg(func(c net.Conn) error {
			return external.WriteAck(c)
		})
	})
}

// Envia mensajes Coordinator a todos los nodos, postulandose a si mismo.
func (hc *HealthChecker) broadcastCoordinator() {
	peerIds := hc.peerRegistry.GetAllPeerIds()
	for _, peerId := range peerIds {
		if err := hc.sendCoordinatorTo(peerId); err != nil {
			slog.Error("Could not reach peer for Coordinator Message", "peer", peerId, "err", err)
			continue
		}
		slog.Info(fmt.Sprintf("Sent Coordinator Message to: ID=%d", peerId))
	}
}

func (hc *HealthChecker) doWithReconnect(peerId int, fn func(*r.PeerLink) error) error {
	if link, ok := hc.peerRegistry.GetLink(peerId); ok {
		if err := fn(link); err == nil {
			return nil
		}
	}
	if !hc.running.Load() {
		return nil
	}
	slog.Error("While doing peer operation, trying reconnecting", "peer", peerId)
	newLink, accepted, err := hc.connectToPeer(peerId, 1)
	if err != nil {
		return err
	}
	if accepted && newLink != nil {
		utils.SpawnWithWG(&hc.wg, func() {
			hc.listenPeer(newLink)
		})
	}
	targetLink, ok := hc.peerRegistry.GetLink(peerId)
	if !ok || targetLink == nil {
		slog.Error("Peer link unavailable after reconnect")
		return errors.New("Peer link unavailable")
	}
	return fn(targetLink)
}

func (hc *HealthChecker) requestElection() {
	hc.emitEvent(Event{eventType: ElectionRequestEv})
}

func (hc *HealthChecker) signalNewLeader(id int32) {
	hc.leaderId.Store(id)
	hc.emitEvent(Event{eventType: LeaderChangedEv})
}

func (hc *HealthChecker) emitEvent(ev Event) {
	if !hc.running.Load() {
		return
	}
	select {
	case hc.eventCh <- ev:
	case <-hc.done:
	}
}
