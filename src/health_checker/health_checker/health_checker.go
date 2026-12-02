package election

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	bully "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/leader_election"
)

type HealthCheckerConfig struct {
	Id                        int
	MonitoredNodes            []string
	HealthCheckerPrefix       string
	HealthCheckerAmount       int
	ConnectionAttempts        int
	ConnectionAttemptsDelayMs int
	ElectionPort              string
	ElectionTimeoutSec        int
	HeartBeatPort             string
	HeartbeatIntervalSec      int
	HeartbeatTimeoutMs        int
	MaxMissedHeartbeats       int
	CoordinatorTimeout        int
	BaseLeaderDeadTimeout     int
	InitialWaitTime           int
	MonitorServiceNodes       bool
	ShowHeartbeatLogs         bool
}

// Nodo Health Checker: Se encarga de monitorear a los demas nodos del sistema, levantandolos
// si se caen. Existe un cluster de nodos HealthChecker, que internamente implementa el
// algoritmo de Bully para elegir al lider encargado de realizar el monitoreo principal.
//   - El nodo lider envia Heartbeats a los nodos monitoreados, esperando acks como respuesta.
//   - Los nodos follower / peer detectan cuando se cae el nodo lider, y en tal caso se dispara
//     una eleccion.
//
// El envio y recepcion de Heartbeats se hace a traves de conexiones UDP, mientras que el
// algoritmo de Bully se da a traves de conexiones TCP entre los nodos del cluster.
type HealthChecker struct {
	config         HealthCheckerConfig
	monitoredNodes []string
	bullyManager   *bully.BullyManager
}

func NewHealthChecker(config HealthCheckerConfig) (*HealthChecker, error) {
	checker := &HealthChecker{
		config:         config,
		monitoredNodes: config.MonitoredNodes,
	}
	bullyConfig := bully.BullyConfig{
		Id:                        config.Id,
		NodePrefix:                config.HealthCheckerPrefix,
		NodeAmount:                config.HealthCheckerAmount,
		ElectionPort:              config.ElectionPort,
		ConnectionAttempts:        config.ConnectionAttempts,
		ConnectionAttemptsDelayMs: config.ConnectionAttemptsDelayMs,
		ElectionTimeoutSec:        config.ElectionTimeoutSec,
		CoordinatorTimeoutSec:     config.CoordinatorTimeout,
		InitialWaitSec:            config.InitialWaitTime,
	}
	hooks := bully.Hooks{
		NewLeaderRole: func(b *bully.BullyManager) bully.Role {
			return NewLeaderRole(checker, b)
		},
		NewFollowerRole: func(b *bully.BullyManager, leaderID int32) bully.Role {
			return NewFollowerRole(checker, b, leaderID)
		},
	}

	bullyManager, err := bully.NewBullyManager(bullyConfig, hooks)
	if err != nil {
		return nil, err
	}
	checker.bullyManager = bullyManager
	return checker, nil
}

func mapToNodeKinds(config HealthCheckerConfig, monitoredNodes []string) map[string]NodeKind {
	targetNodes := map[string]NodeKind{}
	for i := range config.HealthCheckerAmount {
		if i == config.Id {
			continue
		}
		host := bully.ResolveHostName(config.HealthCheckerPrefix, i)
		targetNodes[host] = NodePeer
	}
	if config.MonitorServiceNodes && len(monitoredNodes) > 0 {
		for _, host := range monitoredNodes {
			targetNodes[host] = NodeService
		}
	}
	return targetNodes
}

func (hc *HealthChecker) Start() error {
	done := make(chan struct{})
	hc.handleSignals(done)
	defer close(done)

	return hc.bullyManager.Start()
}

func (hc *HealthChecker) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("SIGTERM signal received")
			hc.bullyManager.Stop()
		case <-done:
			return
		}
	}()
}
