package election

import (
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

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

func (r *WaitingCoordinatorRole) waitForCoordinator() {
	if r.coordinatorCameEarly() {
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

func (r *WaitingCoordinatorRole) coordinatorCameEarly() bool {
	currentLeader := r.hc.leaderId.Load()
	if currentLeader == -1 || r.expectedLeader == -1 {
		return false
	}
	return r.prevLeader != currentLeader || currentLeader >= r.expectedLeader
}

func (r *WaitingCoordinatorRole) randomElectionIdleTime() time.Duration {
	pasos := rand.IntN(8)
	return time.Duration(r.hc.config.InitialWaitTime)*time.Second + time.Duration(pasos)*200*time.Millisecond
}

func (r *WaitingCoordinatorRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
