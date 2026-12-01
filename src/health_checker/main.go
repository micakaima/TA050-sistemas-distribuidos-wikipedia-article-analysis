package main

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	errors "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	checker "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

func loadConfig() (checker.HealthCheckerConfig, error) {
	id, err := strconv.Atoi(os.Getenv("ID"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "ID")
	}

	healthCheckerPrefix := os.Getenv("HEALTH_CHECKER_PREFIX")
	if healthCheckerPrefix == "" {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEALTH_CHECKER_PREFIX")
	}

	healthCheckerAmount, err := strconv.Atoi(os.Getenv("HEALTH_CHECKER_AMOUNT"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEALTH_CHECKER_AMOUNT")
	}

	connectionAttempts, err := strconv.Atoi(os.Getenv("CONNECTION_ATTEMPS"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "CONNECTION_ATTEMPS")
	}

	connectionAttemptsDelayMs, err := strconv.Atoi(os.Getenv("CONNECTION_ATTEMPS_DELAY_MS"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "CONNECTION_ATTEMPS_DELAY_MS")
	}

	electionPort := os.Getenv("ELECTION_PORT")
	if electionPort == "" {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "ELECTION_PORT")
	}

	electionTimeout, err := strconv.Atoi(os.Getenv("ELECTION_TIMEOUT_SEC"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "ELECTION_TIMEOUT_SEC")
	}

	heartBeatPort := os.Getenv("HEART_BEAT_PORT")
	if heartBeatPort == "" {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEART_BEAT_PORT")
	}

	heartbeatInterval, err := strconv.Atoi(os.Getenv("HEARTBEAT_INTERVAL_SEC"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEARTBEAT_INTERVAL_SEC")
	}

	heartbeatTimeout, err := strconv.Atoi(os.Getenv("HEARTBEAT_TIMEOUT_MS"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEARTBEAT_TIMEOUT_MS")
	}

	maxMissedHeartbeats, err := strconv.Atoi(os.Getenv("MAX_MISSED_HEARTBEATS"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "MAX_MISSED_HEARTBEATS")
	}

	coordinatorTimeout, err := strconv.Atoi(os.Getenv("COORDINATOR_TIMEOUT_SEC"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "COORDINATOR_TIMEOUT_SEC")
	}

	baseLeaderDeadTimeout, err := strconv.Atoi(os.Getenv("LEADER_DEAD_TIMEOUT_MS"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "LEADER_DEAD_TIMEOUT_MS")
	}

	initialWaitTime, err := strconv.Atoi(os.Getenv("INITIAL_WAIT_TIME_SEC"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "INITIAL_WAIT_TIME_SEC")
	}

	monitorServiceNodesStr := os.Getenv("MONITOR_SERVICE_NODES")
	if monitorServiceNodesStr == "" {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "MONITOR_SERVICE_NODES")
	}
	monitorServiceNodes := monitorServiceNodesStr == "True"

	showHeartbeatLogsStr := os.Getenv("SHOW_HEARTBEAT_LOGS")
	if showHeartbeatLogsStr == "" {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "SHOW_HEARTBEAT_LOGS")
	}
	showHeartbeatLogs := showHeartbeatLogsStr == "True"

	nodes := os.Getenv("MONITORED_NODES")
	rawMonitoredNodes := []string{}
	if nodes != "" {
		rawMonitoredNodes = strings.Split(nodes, ",")
	}
	monitoredNodes := make([]string, 0, len(rawMonitoredNodes))
	for _, node := range rawMonitoredNodes {
		node = strings.TrimSpace(node)
		if node != "" {
			monitoredNodes = append(monitoredNodes, node)
		}
	}

	return checker.HealthCheckerConfig{
		Id:                        id,
		MonitoredNodes:            monitoredNodes,
		HealthCheckerPrefix:       healthCheckerPrefix,
		HealthCheckerAmount:       healthCheckerAmount,
		ConnectionAttempts:        connectionAttempts,
		ConnectionAttemptsDelayMs: connectionAttemptsDelayMs,
		ElectionPort:              electionPort,
		ElectionTimeoutSec:        electionTimeout,
		HeartBeatPort:             heartBeatPort,
		HeartbeatIntervalSec:      heartbeatInterval,
		HeartbeatTimeoutMs:        heartbeatTimeout,
		MaxMissedHeartbeats:       maxMissedHeartbeats,
		CoordinatorTimeout:        coordinatorTimeout,
		BaseLeaderDeadTimeout:     baseLeaderDeadTimeout,
		InitialWaitTime:           initialWaitTime,
		MonitorServiceNodes:       monitorServiceNodes,
		ShowHeartbeatLogs:         showHeartbeatLogs,
	}, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}
	healthChecker, err := checker.NewHealthChecker(config)
	if err != nil {
		slog.Error("While creating new Health Checker")
		return 1
	}

	if err := healthChecker.Start(); err != nil {
		slog.Error("Health Checker stopped with error", "err", err)
		return 1
	}

	return 0
}

func main() {
	nodeconfig.SetupLogging()
	os.Exit(run())
}
