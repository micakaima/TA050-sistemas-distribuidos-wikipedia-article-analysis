package election

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	bully "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/leader_election"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

// Encapsulamiento del rol Follower / Peer y sus responsabilidades.
// Maneja internamente un HeartbeatResponder que responde a los Heartbeats del lider con Acks.
// Detecta la caida del lider e invoca una eleccion en tal caso.
// Cuando se quiera detener el rol, se señaliza para que se corten sus tareas, y se espera a
// que se terminen de cortar estas mismas, ayudando a evitar race conditions durante las
// transiciones de estado.
type FollowerRole struct {
	hc                  *HealthChecker
	bullyManager        *bully.BullyManager
	responder           *HeartbeatResponder
	leaderId            int32
	stopCh              chan struct{}
	leaderAliveUpdateCh chan struct{}
	wg                  sync.WaitGroup
}

func NewFollowerRole(checker *HealthChecker, bullyManager *bully.BullyManager, leaderId int32) *FollowerRole {
	return &FollowerRole{
		hc:                  checker,
		bullyManager:        bullyManager,
		leaderId:            leaderId,
		stopCh:              make(chan struct{}),
		leaderAliveUpdateCh: make(chan struct{}, 1),
	}
}

func (r *FollowerRole) Start() {
	if r.isStopped() || r.leaderId == int32(r.hc.config.Id) {
		return
	}
	responderHost := bully.ResolveHostName(r.hc.config.HealthCheckerPrefix, r.hc.config.Id)
	responder, err := NewHeartbeatResponder(responderHost, r.hc.config.HeartBeatPort, r.hc.config.ShowHeartbeatLogs, r.onPing)
	if err != nil {
		slog.Error("While creating Health Responder", "err", err)
		return
	}
	if err := responder.Start(); err != nil {
		slog.Error("While starting Health Responder", "err", err)
		return
	}
	r.responder = responder

	utils.SpawnWithWG(&r.wg, func() {
		defer r.responder.Stop()
		r.monitorLeaderLoop()
	})
}

// Escucha caidas de lider, y desencadena una nueva eleccion de lider.
// Para evitar que todos los nodos desencadenen la eleccion al mismo tiempo, se define
// un timeout random para desencadenar la nueva eleccion.
func (r *FollowerRole) monitorLeaderLoop() {
	slog.Info("[FOLLOWER] Entered monitoring leader loop...")

	timeout := r.randomMonitorTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-r.leaderAliveUpdateCh:
			if r.hc.config.ShowHeartbeatLogs {
				slog.Info("[FOLLOWER] Received Leader Update. Reseting Timer...")
			}
			resetTimer(timer, timeout)
		case <-timer.C:
			if r.isStopped() || r.bullyManager.LeaderId() != r.leaderId {
				return
			}
			slog.Info(fmt.Sprintf("[FOLLOWER] Detected Leader Dead: ID=%d", r.leaderId))
			r.bullyManager.RequestElection()
			return
		}
	}
}

func (r *FollowerRole) onPing() {
	select {
	case r.leaderAliveUpdateCh <- struct{}{}:
	case <-r.stopCh:
	default:
	}
}

func (r *FollowerRole) randomMonitorTimeout() time.Duration {
	return time.Duration(r.hc.config.BaseLeaderDeadTimeout)*time.Millisecond + time.Duration(rand.IntN(2000))*time.Millisecond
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

func (r *FollowerRole) isStopped() bool {
	select {
	case <-r.stopCh:
		return true
	default:
		return false
	}
}

func (r *FollowerRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
