package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	qresults "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	aggregator "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/workers/result_aggregator"
)

func loadConfig() (aggregator.Config[*qresults.AboveAverageArticle], error) {
	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return aggregator.Config[*qresults.AboveAverageArticle]{}, errors.New("MOM_HOST environment variable is required")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return aggregator.Config[*qresults.AboveAverageArticle]{}, errors.New("MOM_PORT environment variable is required and must be a number")
	}

	id := 0
	if idStr := os.Getenv("ID"); idStr != "" {
		if val, err := strconv.Atoi(idStr); err == nil {
			id = val
		}
	}

	inputExchangePrefix := os.Getenv("INPUT_EXCHANGE_PREFIX")
	if inputExchangePrefix == "" {
		return aggregator.Config[*qresults.AboveAverageArticle]{}, errors.New("INPUT_EXCHANGE_PREFIX environment variable is required")
	}

	expectedEOFs := 1
	if amountStr := os.Getenv("ABOVE_AVERAGE_FILTER_AMOUNT"); amountStr != "" {
		if val, err := strconv.Atoi(amountStr); err == nil && val > 0 {
			expectedEOFs = val
		}
	}

	gatewayPrefix := os.Getenv("GATEWAY_PREFIX")
	if gatewayPrefix == "" {
		return aggregator.Config[*qresults.AboveAverageArticle]{}, errors.New("GATEWAY_PREFIX environment variable is required")
	}

	heartbeatPort := os.Getenv("HEART_BEAT_PORT")
	if heartbeatPort == "" {
		return aggregator.Config[*qresults.AboveAverageArticle]{}, errors.New("HEART_BEAT_PORT environment variable is required")
	}

	showHeartbeatLogsStr := os.Getenv("SHOW_HEARTBEAT_LOGS")
	if showHeartbeatLogsStr == "" {
		return aggregator.Config[*qresults.AboveAverageArticle]{}, errors.New("SHOW_HEARTBEAT_LOGS environment variable is required")
	}
	showHeartbeatLogs := showHeartbeatLogsStr == "True"

	nodeName := fmt.Sprintf("q5_aggregator_%d", id)

	persistenceConfig, err := nodeconfig.LoadPersistence()
	if err != nil {
		return aggregator.Config[*qresults.AboveAverageArticle]{}, err
	}

	return aggregator.Config[*qresults.AboveAverageArticle]{
		Persistence:         persistenceConfig,
		Id:                  id,
		MomHost:             momHost,
		MomPort:             momPort,
		InputExchangePrefix: inputExchangePrefix,
		NodeName:            nodeName,
		Stage:               utils.Q5AggregatorStage,
		UpstreamStage:       utils.AboveAverageFilterStage,
		QueryCode:           qresults.Q5Code,
		ExpectedMsgCode:     messages.Q5ResultCode,
		ExpectedEOFs:        expectedEOFs,
		GatewayPrefix:       gatewayPrefix,
		HeartbeatPort:       heartbeatPort,
		ShowHeartbeatLogs:   showHeartbeatLogs,
		Handler:             &qresults.Q5Result{},
	}, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}
	worker, err := aggregator.New(config)
	if err != nil {
		slog.Error("While initializing Result Aggregator", "err", err)
		return 1
	}
	worker.Run()
	return 0
}

func main() {
	nodeconfig.SetupLogging()
	os.Exit(run())
}
