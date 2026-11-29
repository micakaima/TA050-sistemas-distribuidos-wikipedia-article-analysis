package election

import (
	"fmt"
	"log/slog"
	"os/exec"
	"strconv"
	"sync"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

type NodeKind int

const (
	NodePeer NodeKind = iota
	NodeService
)

type LeaderRole struct {
	hc             *HealthChecker
	sender         *HeartbeatSender
	monitoredNodes map[string]NodeKind
	stopCh         chan struct{}
	nodeDeadCh     chan string
	wg             sync.WaitGroup
}

func NewLeaderRole(checker *HealthChecker) *LeaderRole {
	bufSize := max(1, len(checker.monitoredNodes))
	return &LeaderRole{
		hc:             checker,
		monitoredNodes: make(map[string]NodeKind),
		stopCh:         make(chan struct{}),
		nodeDeadCh:     make(chan string, bufSize),
	}
}

func (r *LeaderRole) Start() {
	targetNodes := r.getTargetNodes()
	sender := NewHeartbeatSender(r.hc.config, targetNodes, r.onNodeDead)
	if err := sender.Start(); err != nil {
		slog.Debug("While starting Health Sender", "err", err)
		return
	}
	r.sender = sender

	utils.SpawnWithWG(&r.wg, func() {
		defer r.sender.Stop()
		r.reviveDeadNodesLoop()
	})
}

func (r *LeaderRole) reviveDeadNodesLoop() {
	slog.Info("Entered heartbeat sending loop...")
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.hc.done:
			return
		case nodeName := <-r.nodeDeadCh:
			if err := r.raiseFallenNode(nodeName); err != nil {
				slog.Error("While raising fallen node", "err", err)
			}
		}
	}
}

func (r *LeaderRole) raiseFallenNode(nodeName string) error {
	if r.isStopped() {
		return nil
	}
	nodeId, err := strconv.Atoi(nodeName[len(nodeName)-1:])
	if err != nil {
		return err
	}
	if err := restartContainer(nodeName); err != nil {
		slog.Error(fmt.Sprintf("While restarting container %s", nodeName), "err", err)
		return err
	}
	if NodeKind(r.monitoredNodes[nodeName]) == NodePeer {
		waitForPeerRestart(r.stopCh, r.hc.done, 1*time.Second)
		newConn, err := r.hc.connectToPeer(nodeId, r.hc.config.ConnectionAttempts)
		if err != nil {
			return err
		}
		r.hc.peerRegistry.UpdateOutgoingConn(nodeId, newConn)
		if err := external.WriteCoordinator(newConn, uint32(r.hc.config.Id)); err != nil {
			slog.Error("Could not reach peer for Coordinator Message", "err", err)
			return err
		}
		slog.Info(fmt.Sprintf("Sent Coordinator Message to: ID=%d", nodeId))
	}
	if r.sender != nil && r.sender.running.Load() {
		r.sender.restartHeartbeatsFor(nodeName)
	}
	return nil
}

func restartContainer(containerName string) error {
	slog.Info(fmt.Sprintf("Restarting node %s", containerName))
	cmd := exec.Command("docker", "restart", containerName)
	return cmd.Run()
}

func waitForPeerRestart(stopCh <-chan struct{}, done <-chan struct{}, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-stopCh:
		return false
	case <-done:
		return false
	}
}

func (r *LeaderRole) getTargetNodes() []string {
	targetHosts := make([]string, 0, r.hc.config.HealthCheckerAmount-1+len(r.hc.monitoredNodes))
	for i := range r.hc.config.HealthCheckerAmount {
		if i == r.hc.config.Id {
			continue
		}
		host := fmt.Sprintf("%s_%d", r.hc.config.HealthCheckerPrefix, i)
		targetHosts = append(targetHosts, host)
		r.monitoredNodes[host] = NodePeer
	}
	if len(r.hc.monitoredNodes) > 0 {
		for _, host := range r.hc.monitoredNodes {
			targetHosts = append(targetHosts, host)
			r.monitoredNodes[host] = NodeService
		}
	}
	return targetHosts
}

func (r *LeaderRole) onNodeDead(nodeName string) {
	select {
	case r.nodeDeadCh <- nodeName:
	case <-r.stopCh:
	case <-r.hc.done:
	default:
	}
}

func (r *LeaderRole) isStopped() bool {
	select {
	case <-r.stopCh:
		return true
	case <-r.hc.done:
		return true
	default:
		return !r.hc.running.Load()
	}
}

func (r *LeaderRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
