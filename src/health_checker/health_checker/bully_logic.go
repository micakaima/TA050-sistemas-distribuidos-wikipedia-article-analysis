package election

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

type Vote struct {
	ack            bool
	leaderProposal int32
}

func (m *HealthChecker) handleElectionRequest() {
	currentState := m.state.Load()
	if currentState != int32(StateFollower) && currentState != int32(StateWaitingCoordinator) {
		return
	}
	if !m.electionInProgress.CompareAndSwap(false, true) {
		return
	}
	m.state.Store(int32(StateCandidate))
	utils.SpawnWithWG(&m.wg, m.runElection)
}

func (m *HealthChecker) runElection() {
	slog.Info("Starting Election...")
	defer m.electionInProgress.CompareAndSwap(true, false)

	leaderCandidates := make([]int, 0, max(0, m.config.HealthCheckerAmount-m.config.Id-1))
	for candidate := m.config.Id + 1; candidate < m.config.HealthCheckerAmount; candidate++ {
		leaderCandidates = append(leaderCandidates, candidate)
	}

	resultsCh := make(chan Vote, len(leaderCandidates))
	var voteCollection sync.WaitGroup
	for _, candidate := range leaderCandidates {
		utils.SpawnWithWG(&voteCollection, func() {
			m.collectVote(candidate, resultsCh)
		})
	}

	m.waitAndProcessResults(&voteCollection, resultsCh)
}

func (m *HealthChecker) collectVote(candidate int, resultsCh chan Vote) {
	if m.electionCanceled() {
		return
	}
	conn, ok := m.peerRegistry.GetOutgoingTCPConn(candidate)
	if !ok || conn == nil {
		return
	}
	connUpdated, err := m.writeElectionWithReconnect(conn, candidate)
	if err != nil {
		if m.electionCanceled() {
			return
		}
		slog.Debug("While writing Election message", "err", err)
		return
	}
	if connUpdated {
		conn, ok = m.peerRegistry.GetOutgoingTCPConn(candidate)
		if !ok || conn == nil {
			return
		}
	}
	slog.Info(fmt.Sprintf("Sent Election Message to: ID=%d", candidate))

	msgType, err := external.ReadMsgCodeWithDeadline(conn, ELECTION_TIMEOUT)
	if err != nil {
		if m.electionCanceled() {
			return
		}
		slog.Info(fmt.Sprintf("Timeout Election Message for: ID=%d", candidate))
		resultsCh <- Vote{ack: false, leaderProposal: -1}
		return
	}
	if msgType == external.Ack {
		slog.Info(fmt.Sprintf("Received Election Ack from: ID=%d", candidate))
		resultsCh <- Vote{ack: true, leaderProposal: int32(candidate)}
		return
	}
}

func (m *HealthChecker) waitAndProcessResults(voteCollection *sync.WaitGroup, resultsCh chan Vote) {
	if m.electionCanceled() {
		return
	}
	go func() {
		voteCollection.Wait()
		close(resultsCh)
	}()
	for {
		select {
		case vote, ok := <-resultsCh:
			if !ok {
				m.broadcastCoordinator()
				m.signalNewLeader(int32(m.config.Id))
				return
			}
			if vote.ack {
				m.state.Store(int32(StateWaitingCoordinator))
				m.waitCoordinator(m.leaderId.Load(), vote.leaderProposal)
				return
			}
		case <-m.done:
			return
		}
	}
}

func (m *HealthChecker) writeElectionWithReconnect(conn net.Conn, candidate int) (bool, error) {
	err := external.WriteElection(conn, uint32(m.config.Id))
	if err == nil {
		return false, nil
	}
	slog.Debug("While writing Election message", "candidate", candidate, "err", err)
	if m.electionCanceled() {
		return false, nil
	}

	newConn, err := m.tryReconnectToPeer(candidate)
	if err != nil {
		slog.Debug("Could not reconnect to candidate", "candidate", candidate, "err", err)
		return false, err
	}
	if err := external.WriteElection(newConn, uint32(m.config.Id)); err != nil {
		slog.Debug("While writing Election message after reconnect", "candidate", candidate, "err", err)
		return true, err
	}
	return true, nil
}

func (m *HealthChecker) writeCoordinatorWithReconnect(conn net.Conn, candidate int) error {
	err := external.WriteCoordinator(conn, uint32(m.config.Id))
	if err == nil {
		return nil
	}
	slog.Debug("While writing Coordinator message", "candidate", candidate, "err", err)
	if m.electionCanceled() {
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

func (m *HealthChecker) waitCoordinator(prevLeader int32, expectedLeader int32) {
	currentLeader := m.leaderId.Load()
	if prevLeader != currentLeader || currentLeader >= expectedLeader {
		return
	}

	timer := time.NewTimer(COORDINATOR_TIMEOUT)
	defer timer.Stop()

	select {
	case <-m.coordinatorArrivedCh:
		return
	case <-timer.C:
		if !m.electionInProgress.CompareAndSwap(true, false) {
			return
		}
		currentLeader := m.leaderId.Load()
		if prevLeader != currentLeader || currentLeader >= expectedLeader {
			return
		}
		slog.Info("Expected Coordinator Message did not arrive")
		m.requestElection()
		return
	case <-m.done:
		return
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
		if m.state.Load() == int32(StateLeader) {
			connToNotify, ok := m.peerRegistry.GetOutgoingTCPConn(int(candidateId))
			if !ok {
				return
			}
			if err := m.writeCoordinatorWithReconnect(connToNotify, int(candidateId)); err != nil {
				slog.Debug("While writing Election Ack message", "err", err)
			}
			return
		}
		m.requestElection()
	}
}

func (m *HealthChecker) handleIncomingCoordinator(conn net.Conn) {
	newLeader, err := external.ReadCoordinator(conn)
	if err != nil {
		slog.Debug("While reading election message", "err", err)
		return
	}
	slog.Info(fmt.Sprintf("Received Coordinator Message. New leader: %d", newLeader))

	alreadyKnownLeader := m.leaderId.Load() == int32(newLeader)

	if !alreadyKnownLeader {
		m.signalNewLeader(int32(newLeader))
	} else if m.state.Load() != int32(StateFollower) && m.config.Id != int(newLeader) {
		m.emitEvent(Event{eventType: LeaderChangedEv})
	}

	if m.state.Load() == int32(StateWaitingCoordinator) {
		m.signalCoordinatorArrived()
	}
	if m.electionInProgress.Load() {
		slog.Info("Canceling previous election...")
		m.signalCancelElection()
	}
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

func (m *HealthChecker) tryReconnectToPeer(id int) (net.Conn, error) {
	newConn, err := m.connectToPeer(id, 1)
	if err != nil {
		return nil, err
	}
	m.peerRegistry.UpdateOutgoingConn(id, newConn)
	return newConn, nil
}

func (m *HealthChecker) electionCanceled() bool {
	select {
	case <-m.cancelElection:
		return true
	default:
		return false
	}
}

func randomElectionIdleTime() time.Duration {
	pasos := rand.IntN(8)
	return 10*time.Second + time.Duration(pasos)*200*time.Millisecond
}
