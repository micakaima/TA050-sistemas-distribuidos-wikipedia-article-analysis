package main

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"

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

	electionPort := os.Getenv("ELECTION_PORT")
	if electionPort == "" {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "ELECTION_PORT")
	}

	heartBeatPort := os.Getenv("HEART_BEAT_PORT")
	if heartBeatPort == "" {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEART_BEAT_PORT")
	}

	healthCheckerAmount, err := strconv.Atoi(os.Getenv("HEALTH_CHECKER_AMOUNT"))
	if err != nil {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEALTH_CHECKER_AMOUNT")
	}

	nodes := os.Getenv("MONITORED_NODES")
	if nodes == "" {
		return checker.HealthCheckerConfig{}, fmt.Errorf(errors.ConfigSetupError, "MONITORED_NODES")
	}
	rawMonitoredNodes := strings.Split(nodes, ",")
	monitoredNodes := make([]string, 0, len(rawMonitoredNodes))
	for _, node := range rawMonitoredNodes {
		node = strings.TrimSpace(node)
		if node != "" {
			monitoredNodes = append(monitoredNodes, node)
		}
	}

	return checker.HealthCheckerConfig{
		Id:                  id,
		HealthCheckerPrefix: healthCheckerPrefix,
		HealthCheckerAmount: healthCheckerAmount,
		ElectionPort:        electionPort,
		HeartBeatPort:       heartBeatPort,
		MonitoredNodes:      monitoredNodes,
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
	os.Exit(run())
}
