package leaderelection

import (
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"

	r "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/leader_election/peer_registry"
	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

const eventChBufferSize = 64

// BullyManager encapsula la logica de eleccion de lider.
// Permite a un cluster de nodos del mismo tipo tener un nodo considerado lider, y
// en caso de que este se caiga, el resto de nodos lo detecta y se elige un nuevo lider.
type BullyManager struct {
	config       BullyConfig
	hooks        Hooks
	leaderId     atomic.Int32
	listener     net.Listener
	peerRegistry *r.PeerRegistry
	eventCh      chan Event
	done         chan struct{}
	wg           sync.WaitGroup
	running      atomic.Bool
}

func NewBullyManager(config BullyConfig, hooks Hooks) (*BullyManager, error) {
	host := ResolveHostName(config.NodePrefix, config.Id)
	listener, err := net.Listen("tcp", host+":"+config.ElectionPort)
	if err != nil {
		return nil, err
	}
	manager := &BullyManager{
		config:       config,
		hooks:        hooks,
		listener:     listener,
		peerRegistry: r.NewPeerRegistry(),
		eventCh:      make(chan Event, eventChBufferSize),
		done:         make(chan struct{}),
	}
	manager.leaderId.Store(-1)
	manager.running.Store(true)
	return manager, nil
}

func (m *BullyManager) Start() error {
	defer m.listener.Close()

	utils.SpawnWithWG(&m.wg, m.acceptPeerConnections)
	for peerId := range m.config.NodeAmount {
		if peerId == m.config.Id {
			continue
		}
		link, accepted, err := m.connectToPeer(peerId, m.config.ConnectionAttempts)
		if err != nil {
			m.Stop()
			return err
		}
		if accepted {
			utils.SpawnWithWG(&m.wg, func() {
				m.listenPeer(link)
			})
		}
	}
	m.run()
	m.Stop()
	return nil
}

func (m *BullyManager) Stop() {
	if m.running.CompareAndSwap(true, false) {
		close(m.done)
	}
	m.listener.Close()
	m.peerRegistry.ClearRegistry()
	m.wg.Wait()
}

// El nodo empieza asumiendo el rol de WaitingCoordinator.
// Esto ayuda a que, en caso de ser un nodo caido, se le pueda notificar quien es el lider actual,
// y si no recibe ningun mensaje Coordinator en ese intervalo, lanza una eleccion.
// Tambien ayuda a que se levanten todos los nodos del cluster antes de empezar los Heartbeat.
func (m *BullyManager) run() {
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

func (m *BullyManager) handleEvent(ev Event, currentRole Role) Role {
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

// Procesa una peticion para iniciar una eleccion.
// Solo comienza la eleccion si el nodo no es candidato para otra eleccion.
func (m *BullyManager) handleElectionRequestEv(currentRole Role) Role {
	if _, isCandidate := currentRole.(*CandidateRole); isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewCandidateRole(m)
	currentRole.Start()
	return currentRole
}

// Procesa una peticion para esperar a un Coordinator inminente a llegar.
// Solo espera al Coordinator si el nodo forma parte de una eleccion actualmente.
func (m *BullyManager) handleWaitCoordinatorEv(currentRole Role, ev Event) Role {
	if _, isCandidate := currentRole.(*CandidateRole); !isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewWaitingCoordinatorRole(m, ev.prevLeader, ev.expectedNewLeader)
	currentRole.Start()
	return currentRole
}

// Procesa un evento de cambio de lider, asumiendo el nuevo rol correspondiente.
func (m *BullyManager) handleLeaderChangedEv(currentRole Role) Role {
	currentRole.Stop()
	newLeader := m.leaderId.Load()
	if int(newLeader) == m.config.Id {
		currentRole = m.hooks.NewLeaderRole(m)
	} else {
		currentRole = m.hooks.NewFollowerRole(m, newLeader)
	}
	currentRole.Start()
	return currentRole
}

// Escucha mensajes entrantes de otros peers, relacionados con la eleccion de lider
func (m *BullyManager) listenPeer(link *r.PeerLink) {
	defer m.peerRegistry.RemovePeer(link.PeerId, link)

	for m.running.Load() {
		msgType, err := external.ReadMsgCode(link.Conn)
		if err != nil {
			slog.Debug("While reading message type", "err", err)
			return
		}
		switch msgType {
		case external.Ack:
			link.NotifyAck()
		case external.Election:
			m.handleIncomingElection(link)
		case external.Coordinator:
			m.handleIncomingCoordinator(link)
		}
	}
}

// Ante la llegada de un mensaje de Election:
//   - Si el ID del nodo es mayor al ID propuesto del candidato, responde con Ack.
//   - Si por encima de lo anterior, el nodo (self) es el lider actual, envia un Coordinator
//     con su propio ID al emisor original.
func (m *BullyManager) handleIncomingElection(link *r.PeerLink) {
	candidateId, err := external.ReadElection(link.Conn)
	if err != nil {
		slog.Debug("While reading election message", "err", err)
		return
	}
	if uint32(m.config.Id) > candidateId {
		if err := m.SendAckTo(link.PeerId); err != nil {
			slog.Debug("While writing Election Ack message", "err", err)
			return
		}
		slog.Info(fmt.Sprintf("Responded Ack for Election Msg from: %s", m.GetNodeName(int(candidateId))))
		if m.leaderId.Load() == int32(m.config.Id) {
			if err := m.SendCoordinatorTo(link.PeerId); err != nil {
				slog.Debug("While writing Coordinator message", "err", err)
			}
			return
		}
		m.RequestElection()
	}
}

// Ante la llegada de un mensaje Coordinator, se señaliza el evento de nuevo lider.
func (m *BullyManager) handleIncomingCoordinator(link *r.PeerLink) {
	newLeader, err := external.ReadCoordinator(link.Conn)
	if err != nil {
		slog.Debug("While reading Coordinator message", "err", err)
		return
	}
	slog.Info(fmt.Sprintf("Received Coordinator Message. New leader: %s", m.GetNodeName(int(newLeader))))
	m.SignalNewLeader(int32(newLeader))
}

func (m *BullyManager) LeaderId() int32 {
	return m.leaderId.Load()
}

func (m *BullyManager) GetNodeName(id int) string {
	return fmt.Sprintf("%s_%d", m.config.NodePrefix, id)
}

func (hc *BullyManager) RequestElection() {
	hc.emitEvent(Event{eventType: ElectionRequestEv})
}

func (hc *BullyManager) SignalNewLeader(id int32) {
	hc.leaderId.Store(id)
	hc.emitEvent(Event{eventType: LeaderChangedEv})
}

func (hc *BullyManager) emitEvent(ev Event) {
	if !hc.running.Load() {
		return
	}
	select {
	case hc.eventCh <- ev:
	case <-hc.done:
	}
}
