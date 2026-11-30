package election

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
	conn, ok := r.hc.peerRegistry.GetOutgoingTCPConn(candidate)
	if !ok || conn == nil {
		return
	}
	connUpdated, err := r.hc.writeElectionWithReconnect(conn, candidate)
	if err != nil {
		if r.isStopped() {
			return
		}
		slog.Debug("While writing Election message", "err", err)
		return
	}
	if connUpdated {
		conn, ok = r.hc.peerRegistry.GetOutgoingTCPConn(candidate)
		if !ok || conn == nil {
			return
		}
	}
	slog.Info(fmt.Sprintf("Sent Election Message to: ID=%d", candidate))

	msgType, err := r.hc.readMsgCodeWithReconnect(conn, time.Duration(r.hc.config.ElectionTimeoutSec)*time.Second, candidate)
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

// Funcion auxiliar para enviar mensaje Election a traves de una conn, a otro candidato.
// Si falla la escritura, intenta reconectarse una vez al candidato, ante la posibilidad de que
// la conexion haya quedado rota si el candidato se cayo previamente.
// func (r *CandidateRole) writeElectionWithReconnect(conn net.Conn, candidate int) (bool, error) {
// 	err := external.WriteElection(conn, uint32(r.hc.config.Id))
// 	if err == nil {
// 		return false, nil
// 	}
// 	slog.Debug("While writing Election message", "candidate", candidate, "err", err)
// 	if r.isStopped() {
// 		return false, nil
// 	}

// 	newConn, err := r.hc.tryReconnectToPeer(candidate)
// 	if err != nil {
// 		slog.Debug("Could not reconnect to candidate", "candidate", candidate, "err", err)
// 		return false, err
// 	}
// 	if err := external.WriteElection(newConn, uint32(r.hc.config.Id)); err != nil {
// 		slog.Debug("While writing Election message after reconnect", "candidate", candidate, "err", err)
// 		return true, err
// 	}
// 	return true, nil
// }

// Funcion auxiliar para recibir un mensaje MsgCode a traves de una conn, desde otro candidato.
// Si falla la lectura, intenta reconectarse una vez al candidato, ante la posibilidad de que
// la conexion haya quedado rota si el candidato se cayo previamente.
// func (r *CandidateRole) readMsgCodeWithReconnect(conn net.Conn, timeout time.Duration, candidate int) (external.ExternalMsgCode, error) {
// 	msgType, err := external.ReadMsgCodeWithDeadline(conn, timeout)
// 	if err == nil {
// 		return msgType, nil
// 	}
// 	slog.Debug("While reading vote", "candidate", candidate, "err", err)
// 	if r.isStopped() {
// 		return 0, err
// 	}
// 	if utils.IsTimeout(err) {
// 		slog.Info(fmt.Sprintf("Timeout Election Message for: ID=%d", candidate))
// 		return 0, err
// 	}
// 	if !utils.IsBrokenConn(err) {
// 		slog.Info(fmt.Sprintf("Could not collect Vote from: ID=%d", candidate))
// 		return 0, err
// 	}

// 	newConn, err := r.hc.tryReconnectToPeer(candidate)
// 	if err != nil {
// 		slog.Info(fmt.Sprintf("Could not collect Vote from: ID=%d", candidate))
// 		return 0, err
// 	}
// 	return external.ReadMsgCodeWithDeadline(newConn, timeout)
// }

func (r *CandidateRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
