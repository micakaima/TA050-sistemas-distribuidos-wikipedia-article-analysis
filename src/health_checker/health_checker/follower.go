package election

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

type FollowerRole struct {
	hc                  *HealthChecker
	responder           *HeartbeatResponder
	leaderId            int32
	stopCh              chan struct{}
	leaderAliveUpdateCh chan struct{}
	wg                  sync.WaitGroup
}

func NewFollowerRole(checker *HealthChecker, leaderId int32) *FollowerRole {
	return &FollowerRole{
		hc:                  checker,
		leaderId:            leaderId,
		stopCh:              make(chan struct{}),
		leaderAliveUpdateCh: make(chan struct{}, 1),
	}
}

func (r *FollowerRole) Start() {
	if r.leaderId == int32(r.hc.config.Id) {
		return
	}
	responder, err := NewHeartbeatResponder(r.hc.config.Id, r.hc.config.HeartBeatPort, r.onPing)
	if err != nil {
		slog.Debug("While creating Health Responder", "err", err)
		return
	}
	if err := responder.Start(); err != nil {
		slog.Debug("While starting Health Responder", "err", err)
		return
	}
	r.responder = responder

	utils.SpawnWithWG(&r.wg, func() {
		defer r.responder.Stop()
		r.monitorLeaderLoop()
	})
}

func (r *FollowerRole) monitorLeaderLoop() {
	slog.Info("Entered monitoring leader loop...")

	timeout := r.randomMonitorTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-r.hc.done:
			return
		case <-r.leaderAliveUpdateCh:
			slog.Info("Received Leader Update. Reseting Timer...")
			resetTimer(timer, timeout)
		case <-timer.C:
			if r.hc.leaderId.Load() != r.leaderId {
				return
			}
			slog.Info(fmt.Sprintf("Detected Leader Dead: ID=%d", r.leaderId))
			r.hc.requestElection()
			return
		}
	}
}

func (r *FollowerRole) onPing() {
	select {
	case r.leaderAliveUpdateCh <- struct{}{}:
	case <-r.stopCh:
	case <-r.hc.done:
	default:
	}
}

func (r *FollowerRole) randomMonitorTimeout() time.Duration {
	return time.Duration(r.hc.config.BaseLeaderDeadTimeout)*time.Second + time.Duration(rand.IntN(2000))*time.Millisecond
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

func (r *FollowerRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
