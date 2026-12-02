package leaderelection

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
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
	b      *Bully
	stopCh chan struct{}
	wg     sync.WaitGroup
}

func NewCandidateRole(checker *Bully) *CandidateRole {
	return &CandidateRole{
		b:      checker,
		stopCh: make(chan struct{}),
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

// Se envian mensajes Election a todos los nodos peer con un ID mayor.
func (r *CandidateRole) Start() {
	utils.SpawnWithWG(&r.wg, func() {
		slog.Info("Starting Election...")
		if r.isStopped() {
			return
		}

		leaderCandidates := make([]int, 0, max(0, r.b.cfg.PeerAmount-r.b.cfg.ID-1))
		for candidate := r.b.cfg.ID + 1; candidate < r.b.cfg.PeerAmount; candidate++ {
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
	conn, ok := r.b.peerConn(candidate)
	if !ok || conn == nil {
		return
	}
	connUpdated, err := r.b.writeElectionWithReconnect(conn, candidate)
	if err != nil {
		if r.isStopped() {
			return
		}
		slog.Debug("While writing Election message", "err", err)
		return
	}
	if connUpdated {
		conn, ok = r.b.peerConn(candidate)
		if !ok || conn == nil {
			return
		}
	}
	slog.Info(fmt.Sprintf("Sent Election Message to: ID=%d", candidate))

	msgType, err := r.b.readMsgCodeWithReconnect(conn, time.Duration(r.b.cfg.ElectionTimeoutSec)*time.Second, candidate)
	if err != nil {
		if r.isStopped() {
			return
		}
		resultsCh <- Vote{ack: false, leaderProposal: -1}
		return
	}
	if msgType == external.Ack {
		slog.Info(fmt.Sprintf("Received Election Ack from: ID=%d", candidate))
		resultsCh <- Vote{ack: true, leaderProposal: int32(candidate)}
		return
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
				r.b.broadcastCoordinator()
				r.b.signalNewLeader(int32(r.b.cfg.ID))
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

func (r *CandidateRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
