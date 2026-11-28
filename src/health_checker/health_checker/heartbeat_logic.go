package election

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os/exec"
	"strconv"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
)

func (m *HealthChecker) heartbeatLoop(stopCh <-chan struct{}) {
	currentLeader := int(m.leaderId.Load())
	if m.config.Id != currentLeader {
		return
	}

	slog.Info("Entered heartbeat sending loop...")
	if err := m.startOrCreateHeartbeatSender(); err != nil {
		slog.Debug("While starting Health Sender", "err", err)
		return
	}
	defer m.cancelHeartbeatSender()

	for m.running.Load() {
		select {
		case <-stopCh:
			return
		case <-m.done:
			return
		case nodeName := <-m.nodeDeadCh:
			m.raiseFallenNode(nodeName, stopCh)
		}
	}
}

func (m *HealthChecker) monitoringLoop(stopCh <-chan struct{}) {
	monitoredLeader := int(m.leaderId.Load())
	if m.config.Id == monitoredLeader {
		return
	}

	slog.Info("Entered monitoring leader loop...")
	if err := m.startOrCreateHeartbeatResponder(); err != nil {
		slog.Debug("While starting Health Responder", "err", err)
		return
	}
	defer m.cancelHeartbeatResponder()

	timeout := randomMonitorTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for m.running.Load() {
		select {
		case <-stopCh:
			return
		case <-m.done:
			return
		case <-m.leaderAliveUpdateCh:
			slog.Info("Received Leader Update. Reseting Timer...")
			resetTimer(timer, timeout)
		case <-timer.C:
			currentLeader := m.leaderId.Load()
			if int(currentLeader) != monitoredLeader {
				return
			}
			slog.Info(fmt.Sprintf("Detected Leader Dead: ID=%d", monitoredLeader))
			m.requestElection()
			return
		}
	}
}

func (m *HealthChecker) handleHeartbeat(conn net.Conn) {
	peerId, err := external.ReadHeartbeat(conn)
	if err != nil {
		slog.Debug("While reading heartbeat message", "err", err)
		return
	}
	m.signalLeaderAlive()
	if err := external.WriteAck(conn); err != nil {
		slog.Debug("While writing Heartbeat Ack message", "err", err)
		return
	}
	slog.Info(fmt.Sprintf("Responded Heartbeat Msg to: ID=%d", peerId))
}

func (m *HealthChecker) getTargetNodes() []string {
	targetHosts := make([]string, 0, m.config.HealthCheckerAmount-1)
	for i := range m.config.HealthCheckerAmount {
		if i == m.config.Id {
			continue
		}
		host := fmt.Sprintf("%s_%d", m.config.HealthCheckerPrefix, i)
		targetHosts = append(targetHosts, host)
	}
	if len(m.monitoredNodes) > 0 {
		targetHosts = append(targetHosts, m.monitoredNodes...)
	}
	return targetHosts
}

func (m *HealthChecker) raiseFallenNode(nodeName string, stopCh <-chan struct{}) error {
	nodeId, err := strconv.Atoi(nodeName[len(nodeName)-1:])
	if err != nil {
		return err
	}
	m.peerRegistry.RemovePeer(nodeId)
	if err := restartContainer(nodeName); err != nil {
		slog.Error(fmt.Sprintf("While restarting container %s", nodeName), "err", err)
		return err
	}
	waitForPeerRestart(stopCh, m.done, 1*time.Second)
	newConn, err := m.connectToPeer(nodeId, CONNECTION_ATTEMPTS)
	if err != nil {
		return err
	}
	m.peerRegistry.AddOutgoingTCPConn(nodeId, newConn)
	if err := external.WriteCoordinator(newConn, uint32(m.config.Id)); err != nil {
		slog.Error("Could not reach peer for Coordinator Message", "err", err)
		return err
	}
	slog.Info(fmt.Sprintf("Sent Coordinator Message to: ID=%d", nodeId))
	if m.heartbeatSender != nil && m.heartbeatSender.running.Load() {
		m.heartbeatSender.restartHeartbeatsFor(nodeName)
	}
	return nil
}

func (m *HealthChecker) startOrCreateHeartbeatSender() error {
	if m.heartbeatSender == nil {
		targetNodes := m.getTargetNodes()
		sender := NewHeartbeatSender(m.config.Id, targetNodes, m.config.HeartBeatPort, m.signalNodeDead)
		m.heartbeatSender = sender
		if err := m.heartbeatSender.Start(); err != nil {
			return err
		}
	} else if !m.heartbeatSender.running.Load() {
		if err := m.heartbeatSender.Start(); err != nil {
			return err
		}
	}
	return nil
}

func (m *HealthChecker) startOrCreateHeartbeatResponder() error {
	if m.heartbeatResponder == nil {
		responder, err := NewHeartbeatResponder(m.config.Id, m.config.HeartBeatPort, m.signalLeaderAlive)
		if err != nil {
			return err
		}
		m.heartbeatResponder = responder
		if err := m.heartbeatResponder.Start(); err != nil {
			return err
		}
	} else if !m.heartbeatResponder.running.Load() {
		if err := m.heartbeatResponder.Start(); err != nil {
			return err
		}
	}
	return nil
}

func (m *HealthChecker) cancelHeartbeatSender() {
	if m.heartbeatSender != nil {
		m.heartbeatSender.Stop()
		m.heartbeatSender = nil
	}
}

func (m *HealthChecker) cancelHeartbeatResponder() {
	if m.heartbeatResponder != nil {
		m.heartbeatResponder.Stop()
		m.heartbeatResponder = nil
	}
}

func randomMonitorTimeout() time.Duration {
	return 5*time.Second + time.Duration(rand.IntN(2000))*time.Millisecond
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
