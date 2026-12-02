package election

import (
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

// Encapsulamiento del rol WaitingCoordinator y sus responsabilidades.
// El nodo Health Checker asume este rol cuando recibio un Ack previamente durante una eleccion
// que inicio, y se encuentra esperando el inminente mensaje Coordinator del lider que gano.
// Cuando se quiera detener el rol, se señaliza para que se corten sus tareas, y se espera a
// que se terminen de cortar estas mismas, ayudando a evitar race conditions durante las
// transiciones de estado.
type WaitingCoordinatorRole struct {
	hc             *HealthChecker
	prevLeader     int32
	expectedLeader int32
	stopCh         chan struct{}
	wg             sync.WaitGroup
}

func NewWaitingCoordinatorRole(checker *HealthChecker, prevLeader int32, expectedLeader int32) *WaitingCoordinatorRole {
	return &WaitingCoordinatorRole{
		hc:             checker,
		prevLeader:     prevLeader,
		expectedLeader: expectedLeader,
		stopCh:         make(chan struct{}),
	}
}

func (r *WaitingCoordinatorRole) Start() {
	utils.SpawnWithWG(&r.wg, func() {
		if r.expectedLeader == -1 {
			r.waitInitialLeader()
		} else {
			r.waitForCoordinator()
		}
	})
}

// Si el nodo fue recien levantado (lider=-1), espera un lider inicial por determinado tiempo,
// y en caso de no recibir ninguno, inicia una eleccion.
func (r *WaitingCoordinatorRole) waitInitialLeader() {
	timeout := r.randomElectionIdleTime()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-r.stopCh:
		return
	case <-r.hc.done:
		return
	case <-timer.C:
		if r.hc.running.Load() && r.hc.leaderId.Load() == -1 {
			slog.Info("Initial leader wait timed out; requesting election")
			r.hc.requestElection()
		}
		return
	}
}

// Espera por un mensaje Coordinator de una eleccion previa.
// Si el coordinador llego antes de la espera, cancela la espera.
// Si el coordinador no llego despues de un determinado tiempo (por ej. el nuevo lider se
// cayo apenas inicio) entonces vuelve a iniciar una eleccion.
func (r *WaitingCoordinatorRole) waitForCoordinator() {
	if r.isStopped() || r.coordinatorCameEarly() {
		return
	}
	timer := time.NewTimer(time.Duration(r.hc.config.CoordinatorTimeout) * time.Second)
	defer timer.Stop()

	select {
	case <-r.stopCh:
		return
	case <-r.hc.done:
		return
	case <-timer.C:
		if !r.hc.running.Load() || r.coordinatorCameEarly() {
			return
		}
		slog.Info("Expected Coordinator Message did not arrive")
		r.hc.requestElection()
		return
	}
}

// Evalua si se recibio un mensaje Coordinator antes de empezar a esperarlo.
func (r *WaitingCoordinatorRole) coordinatorCameEarly() bool {
	currentLeader := r.hc.leaderId.Load()
	if currentLeader == -1 || r.expectedLeader == -1 {
		return false
	}
	return r.prevLeader != currentLeader && currentLeader >= r.expectedLeader
}

func (r *WaitingCoordinatorRole) randomElectionIdleTime() time.Duration {
	pasos := rand.IntN(8)
	return time.Duration(r.hc.config.InitialWaitTime)*time.Second + time.Duration(pasos)*200*time.Millisecond
}

func (r *WaitingCoordinatorRole) isStopped() bool {
	select {
	case <-r.stopCh:
		return true
	case <-r.hc.done:
		return true
	default:
		return !r.hc.running.Load()
	}
}

func (r *WaitingCoordinatorRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
