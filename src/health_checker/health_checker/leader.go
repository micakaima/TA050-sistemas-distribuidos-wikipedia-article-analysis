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

// Encapsulamiento del rol Leader y sus responsabilidades.
// Maneja internamente un HeartbeatSender que envia Heartbeats periodicos a todos los nodos
// que monitorea, incluyendo otros peers del cluster de Health Checkers.
// Cuando se quiera detener el rol, se señaliza para que se corten sus tareas, y se espera a
// que se terminen de cortar estas mismas, ayudando a evitar race conditions durante las
// transiciones de estado.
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

// Escucha caidas de nodos, y provoca el posterior levantamiento del nodo.
func (r *LeaderRole) reviveDeadNodesLoop() {
	slog.Info("[LEADER] Entered heartbeat sending loop...")
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.hc.bully.Done():
			return
		case nodeName := <-r.nodeDeadCh:
			utils.SpawnWithWG(&r.wg, func() {
				if err := r.raiseFallenNode(nodeName); err != nil {
					slog.Error("While raising fallen node", "err", err)
				}
			})
		}
	}
}

// Levanta el contenedor de un nodo especificado.
// Si el nodo es un nodo peer (otro Health Checker), adicionalmente se envia el mensaje
// Coordinator para avisarle quien es el lider actual.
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
		waitForPeerRestart(r.stopCh, r.hc.bully.Done(), 1*time.Second)
		newConn, err := r.hc.bully.ConnectToPeer(nodeId, r.hc.config.ConnectionAttempts)
		if err != nil {
			return err
		}
		r.hc.bully.Registry().UpdateOutgoingConn(nodeId, newConn)
		if err := external.WriteCoordinator(newConn, uint32(r.hc.config.Id)); err != nil {
			slog.Error("Could not reach peer for Coordinator Message", "err", err)
			return err
		}
		slog.Info(fmt.Sprintf("[LEADER] Sent Coordinator Message to: ID=%d", nodeId))
	}
	if r.sender != nil && r.sender.running.Load() {
		r.sender.restartHeartbeatsFor(nodeName)
	}
	return nil
}

func restartContainer(containerName string) error {
	slog.Info(fmt.Sprintf("[LEADER] Restarting node %s", containerName))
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
	if r.hc.config.MonitorServiceNodes && len(r.hc.monitoredNodes) > 0 {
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
	case <-r.hc.bully.Done():
	default:
	}
}

func (r *LeaderRole) isStopped() bool {
	select {
	case <-r.stopCh:
		return true
	case <-r.hc.bully.Done():
		return true
	default:
		return !r.hc.bully.Running()
	}
}

func (r *LeaderRole) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}
