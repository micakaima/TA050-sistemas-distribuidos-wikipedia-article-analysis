package election

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/leaderelection"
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
// algoritmo de Bully (paquete leaderelection) para elegir al lider encargado de realizar el
// monitoreo principal.
//   - El nodo lider envia Heartbeats a los nodos monitoreados, esperando acks como respuesta.
//   - Los nodos follower / peer detectan cuando se cae el nodo lider, y en tal caso se dispara
//     una eleccion.
//
// El envio y recepcion de Heartbeats se hace a traves de conexiones UDP, mientras que el
// algoritmo de Bully se da a traves de conexiones TCP entre los nodos del cluster.
type HealthChecker struct {
	config         HealthCheckerConfig
	monitoredNodes []string
	bully          *leaderelection.Bully
}

func NewHealthChecker(config HealthCheckerConfig) (*HealthChecker, error) {
	checker := &HealthChecker{
		config:         config,
		monitoredNodes: config.MonitoredNodes,
	}
	bully, err := leaderelection.New(leaderelection.Config{
		ID:                        config.Id,
		PeerPrefix:                config.HealthCheckerPrefix,
		PeerAmount:                config.HealthCheckerAmount,
		Port:                      config.ElectionPort,
		ConnectionAttempts:        config.ConnectionAttempts,
		ConnectionAttemptsDelayMs: config.ConnectionAttemptsDelayMs,
		ElectionTimeoutSec:        config.ElectionTimeoutSec,
		CoordinatorTimeoutSec:     config.CoordinatorTimeout,
		InitialWaitTimeSec:        config.InitialWaitTime,
		StrictPeers:               true,
	}, leaderelection.Hooks{
		NewLeaderRole: func(*leaderelection.Bully) leaderelection.Role {
			return NewLeaderRole(checker)
		},
		NewFollowerRole: func(_ *leaderelection.Bully, leaderID int32) leaderelection.Role {
			return NewFollowerRole(checker, leaderID)
		},
	})
	if err != nil {
		return nil, err
	}
	checker.bully = bully
	return checker, nil
}

func (hc *HealthChecker) Start() error {
	done := make(chan struct{})
	hc.handleSignals(done)
	defer close(done)
	return hc.bully.Start()
}

func (hc *HealthChecker) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("SIGTERM signal received")
			hc.bully.Stop()
		case <-done:
			return
		}
	}()
}
