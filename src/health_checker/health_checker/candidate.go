package election

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

type Vote struct {
	ack            bool
	leaderProposal int32
}

// Encapsulamiento del rol Candidate y sus responsabilidades.
// El nodo Health Checker asume este rol cuando es un candidato para la eleccion de lider.
// Cuando se quiera detener el rol, se señaliza para que se corten sus tareas, y se espera a
// que se terminen de cortar estas mismas, ayudando a evitar race conditions durante las
// transiciones de estado.
type CandidateRole struct {
	hc     *HealthChecker
	stopCh chan struct{}
	wg     sync.WaitGroup
}

func NewCandidateRole(checker *HealthChecker) *CandidateRole {
	return &CandidateRole{
		hc:     checker,
		stopCh: make(chan struct{}),
	}
}

func (r *CandidateRole) isStopped() bool {
	select {
	case <-r.stopCh:
		return true
	case <-r.hc.done:
		return true
	default:
		return !r.hc.running.Load()
	}
}

// Se envian mensajes Election a todos los nodos peer con un ID mayor.
func (r *CandidateRole) Start() {
	utils.SpawnWithWG(&r.wg, func() {
		slog.Info("Starting Election...")
		if r.isStopped() {
			return
		}

		leaderCandidates := make([]int, 0, max(0, r.hc.config.HealthCheckerAmount-r.hc.config.Id-1))
		for candidate := r.hc.config.Id + 1; candidate < r.hc.config.HealthCheckerAmount; candidate++ {
			leaderCandidates = append(leaderCandidates, candidate)
		}

		resultsCh := make(chan Vote, len(leaderCandidates))
		var voteCollection sync.WaitGroup
		for _, candidate := range leaderCandidates {
			utils.SpawnWithWG(&voteCollection, func() {
				r.collectVote(candidate, resultsCh)
			})
		}
		r.waitAndProcessResults(&voteCollection, resultsCh)
	})
}

// Envia un mensaje Election al candidato especificado, esperando un Ack o timeout de respuesta.
func (r *CandidateRole) collectVote(candidate int, resultsCh chan Vote) {
	if r.isStopped() {
		return
	}

	var ackCh <-chan struct{}
	if existingLink, ok := r.hc.peerRegistry.GetLink(candidate); ok && existingLink != nil {
		ackCh = existingLink.SetAckWaiter()
		defer existingLink.ClearAckWaiter()
	}

	if err := r.hc.sendElectionTo(candidate); err != nil {
		if r.isStopped() {
			return
		}
		slog.Debug("While writing Election message", "err", err)
		resultsCh <- Vote{ack: false, leaderProposal: -1}
		return
	}

	link, ok := r.hc.peerRegistry.GetLink(candidate)
	if !ok || link == nil {
		if !r.isStopped() {
			resultsCh <- Vote{ack: false, leaderProposal: -1}
		}
		return
	}
	if ackCh == nil {
		ackCh = link.SetAckWaiter()
		defer link.ClearAckWaiter()
	}
	slog.Info(fmt.Sprintf("Sent Election Message to: ID=%d", candidate))

	timer := time.NewTimer(time.Duration(r.hc.config.ElectionTimeoutSec) * time.Second)
	defer timer.Stop()

	select {
	case <-r.stopCh:
		return
	case <-r.hc.done:
		return
	case <-ackCh:
		if r.isStopped() {
			return
		}
		slog.Info(fmt.Sprintf("Received Election Ack from: ID=%d", candidate))
		resultsCh <- Vote{ack: true, leaderProposal: int32(candidate)}
	case <-timer.C:
		if r.isStopped() {
			return
		}
		slog.Info(fmt.Sprintf("Timeout Election Message for: ID=%d", candidate))
		resultsCh <- Vote{ack: false, leaderProposal: -1}
	}
}

// Si el nodo, a partir de la eleccion que inicio previamente, recibio algun Ack de respuesta,
// se emite un evento para señalizar la espera del inminente mensaje Coordinator.
// Si no recibio ningun Ack, se autodesigna como lider, y broadcastea el mensaje Coordinator.
func (r *CandidateRole) waitAndProcessResults(voteCollection *sync.WaitGroup, resultsCh chan Vote) {
	if r.isStopped() {
		return
	}
	go func() {
		voteCollection.Wait()
		close(resultsCh)
	}()
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.hc.done:
			return
		case vote, ok := <-resultsCh:
			if r.isStopped() {
				return
			}
			if !ok {
				r.hc.broadcastCoordinator()
				r.hc.signalNewLeader(int32(r.hc.config.Id))
				return
			}
			if vote.ack {
				prevLeader := r.hc.leaderId.Load()
				r.hc.emitEvent(Event{
					eventType:         WaitCoordinatorEv,
					prevLeader:        prevLeader,
					expectedNewLeader: vote.leaderProposal,
				})
				return
			}
		}
	}
}

func (r *CandidateRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
