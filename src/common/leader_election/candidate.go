package leaderelection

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
// El nodo asume este rol cuando es un candidato para la eleccion de lider.
// Cuando se quiera detener el rol, se señaliza para que se corten sus tareas, y se espera a
// que se terminen de cortar estas mismas, ayudando a evitar race conditions durante las
// transiciones de estado.
type CandidateRole struct {
	b      *BullyManager
	stopCh chan struct{}
	wg     sync.WaitGroup
}

func NewCandidateRole(bullyManager *BullyManager) *CandidateRole {
	return &CandidateRole{
		b:      bullyManager,
		stopCh: make(chan struct{}),
	}
}

// Se envian mensajes Election a todos los nodos peer con un ID mayor.
func (r *CandidateRole) Start() {
	utils.SpawnWithWG(&r.wg, func() {
		slog.Info("Starting Election...")
		if r.isStopped() {
			return
		}

		leaderCandidates := make([]int, 0, max(0, r.b.config.NodeAmount-r.b.config.Id-1))
		for candidate := r.b.config.Id + 1; candidate < r.b.config.NodeAmount; candidate++ {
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
	ackCh, cleanupAck := r.prepareAckWaiter(candidate)
	defer cleanupAck()

	if err := r.b.SendElectionTo(candidate); err != nil {
		if r.isStopped() {
			return
		}
		slog.Info(fmt.Sprintf("Could not collect vote from: %s", r.b.GetNodeName(candidate)))
		resultsCh <- Vote{ack: false, leaderProposal: -1}
		return
	}
	ackCh, cleanupUpdatedAck := r.updateAckWaiterIfNeeded(candidate, ackCh)
	defer cleanupUpdatedAck()
	if ackCh == nil {
		if r.isStopped() {
			return
		}
		resultsCh <- Vote{ack: false, leaderProposal: -1}
		return
	}

	slog.Info(fmt.Sprintf("Sent Election Message to: %s", r.b.GetNodeName(candidate)))

	vote, ok := r.awaitVoteAnswer(candidate, ackCh)
	if !ok {
		return
	}
	resultsCh <- vote
}

// Funcion auxiliar para preparar el canal desde donde se escuchara el Ack de respuesta del candidato.
func (r *CandidateRole) prepareAckWaiter(candidate int) (<-chan struct{}, func()) {
	existingLink, ok := r.b.peerRegistry.GetLink(candidate)
	if !ok || existingLink == nil {
		return nil, func() {}
	}
	ackCh := existingLink.SetAckWaiter()
	return ackCh, existingLink.ClearAckWaiter
}

// Funcion auxiliar para actualizar el canal de escucha del Ack, si hubo reconexion con el candidato
// de por medio.
func (r *CandidateRole) updateAckWaiterIfNeeded(candidate int, currentAckCh <-chan struct{}) (<-chan struct{}, func()) {
	if currentAckCh != nil {
		return currentAckCh, func() {}
	}
	return r.prepareAckWaiter(candidate)
}

// Espera la respuesta a la eleccion del candidato especificado, con timeout.
func (r *CandidateRole) awaitVoteAnswer(candidate int, ackCh <-chan struct{}) (Vote, bool) {
	timer := time.NewTimer(time.Duration(r.b.config.ElectionTimeoutSec) * time.Second)
	defer timer.Stop()

	select {
	case <-r.stopCh:
		return Vote{}, false
	case <-r.b.done:
		return Vote{}, false
	case <-ackCh:
		if r.isStopped() {
			return Vote{}, false
		}
		slog.Info(fmt.Sprintf("Received Election Ack from: %s", r.b.GetNodeName(candidate)))
		return Vote{ack: true, leaderProposal: int32(candidate)}, true
	case <-timer.C:
		if r.isStopped() {
			return Vote{}, false
		}
		slog.Info(fmt.Sprintf("Timeout Election Message for: %s", r.b.GetNodeName(candidate)))
		return Vote{ack: false, leaderProposal: -1}, true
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
		case <-r.b.done:
			return
		case vote, ok := <-resultsCh:
			if r.isStopped() {
				return
			}
			if !ok {
				r.b.BroadcastCoordinator()
				r.b.SignalNewLeader(int32(r.b.config.Id))
				return
			}
			if vote.ack {
				prevLeader := r.b.leaderId.Load()
				r.b.emitEvent(Event{
					eventType:         WaitCoordinatorEv,
					prevLeader:        prevLeader,
					expectedNewLeader: vote.leaderProposal,
				})
				return
			}
		}
	}
}

func (r *CandidateRole) isStopped() bool {
	select {
	case <-r.stopCh:
		return true
	case <-r.b.done:
		return true
	default:
		return !r.b.running.Load()
	}
}

func (r *CandidateRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
