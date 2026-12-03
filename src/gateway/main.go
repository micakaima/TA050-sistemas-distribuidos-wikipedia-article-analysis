package main

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/gateway/gateway"
)

func loadConfig() (gateway.GatewayConfig, error) {
	id, err := strconv.Atoi(os.Getenv("ID"))
	if err != nil {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "ID")
	}

	serverHost := os.Getenv("SERVER_HOST")
	if serverHost == "" {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "SERVER_HOST")
	}

	serverPort := os.Getenv("SERVER_PORT")
	if serverPort == "" {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "SERVER_PORT")
	}

	columnFilterAmount, err := strconv.Atoi(os.Getenv("COLUMN_FILTER_AMOUNT"))
	if err != nil {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "COLUMN_FILTER_AMOUNT")
	}

	columnFilterPrefix := os.Getenv("COLUMN_FILTER_PREFIX")
	if columnFilterPrefix == "" {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "COLUMN_FILTER_PREFIX")
	}

	outputQueueName := os.Getenv("OUTPUT_QUEUE")
	if outputQueueName == "" {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "OUTPUT_QUEUE")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "MOM_HOST")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "MOM_PORT")
	}

	gatewayPrefix := os.Getenv("GATEWAY_PREFIX")
	if gatewayPrefix == "" {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "GATEWAY_PREFIX")
	}

	heartbeatPort := os.Getenv("HEART_BEAT_PORT")
	if heartbeatPort == "" {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "HEART_BEAT_PORT")
	}

	showHeartbeatLogsStr := os.Getenv("SHOW_HEARTBEAT_LOGS")
	if showHeartbeatLogsStr == "" {
		return gateway.GatewayConfig{}, fmt.Errorf(gateway.ConfigSetupError, "SHOW_HEARTBEAT_LOGS")
	}
	showHeartbeatLogs := showHeartbeatLogsStr == "True"

	persistenceConfig, err := nodeconfig.LoadPersistence()
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	return gateway.GatewayConfig{
		Persistence:        persistenceConfig,
		Id:                 id,
		ServerHost:         serverHost,
		ServerPort:         serverPort,
		ColumnFilterAmount: columnFilterAmount,
		ColumnFilterPrefix: columnFilterPrefix,
		MomHost:            momHost,
		MomPort:            momPort,
		GatewayPrefix:      gatewayPrefix,
		HeartbeatPort:      heartbeatPort,
		ShowHeartbeatLogs:  showHeartbeatLogs,
		ExpectedQueries:    5,
	}, nil

}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}
	gateway, err := gateway.NewGateway(config)
	if err != nil {
		slog.Error("While creating new Gateway")
		return 1
	}

	if err := gateway.Run(); err != nil {
		slog.Error("Gateway stopped with error", "err", err)
		return 1
	}

	return 0
}

func main() {
	nodeconfig.SetupLogging()
	os.Exit(run())
}
