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
		eventCh:      make(chan Event),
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

func (m *BullyManager) handleElectionRequestEv(currentRole Role) Role {
	if _, isCandidate := currentRole.(*CandidateRole); isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewCandidateRole(m)
	currentRole.Start()
	return currentRole
}

func (m *BullyManager) handleWaitCoordinatorEv(currentRole Role, ev Event) Role {
	if _, isCandidate := currentRole.(*CandidateRole); !isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewWaitingCoordinatorRole(m, ev.prevLeader, ev.expectedNewLeader)
	currentRole.Start()
	return currentRole
}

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
		slog.Info(fmt.Sprintf("Responded Ack for Election Msg from: ID=%d", candidateId))
		if m.leaderId.Load() == int32(m.config.Id) {
			if err := m.SendCoordinatorTo(link.PeerId); err != nil {
				slog.Debug("While writing Coordinator message", "err", err)
			}
			return
		}
		m.RequestElection()
	}
}

func (m *BullyManager) handleIncomingCoordinator(link *r.PeerLink) {
	newLeader, err := external.ReadCoordinator(link.Conn)
	if err != nil {
		slog.Debug("While reading Coordinator message", "err", err)
		return
	}
	slog.Info(fmt.Sprintf("Received Coordinator Message. New leader: %d", newLeader))
	m.SignalNewLeader(int32(newLeader))
}

func (m *BullyManager) LeaderId() int32 {
	return m.leaderId.Load()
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
