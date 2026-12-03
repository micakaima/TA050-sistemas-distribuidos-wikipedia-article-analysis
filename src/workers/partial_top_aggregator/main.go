package main

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	errors "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	aggregator "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/workers/partial_top_aggregator/partial_top_aggregator"
)

func loadConfig() (aggregator.PartialTopAggregatorConfig, error) {
	id, err := strconv.Atoi(os.Getenv("ID"))
	if err != nil {
		return aggregator.PartialTopAggregatorConfig{}, fmt.Errorf(errors.ConfigSetupError, "ID")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return aggregator.PartialTopAggregatorConfig{}, fmt.Errorf(errors.ConfigSetupError, "MOM_HOST")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return aggregator.PartialTopAggregatorConfig{}, fmt.Errorf(errors.ConfigSetupError, "MOM_PORT")
	}

	partialTopAggregatorPrefix := os.Getenv("PARTIAL_TOP_AGGREGATOR_PREFIX")
	if partialTopAggregatorPrefix == "" {
		return aggregator.PartialTopAggregatorConfig{}, fmt.Errorf(errors.ConfigSetupError, "PARTIAL_TOP_AGGREGATOR_PREFIX")
	}

	q4AggregatorPrefix := os.Getenv("Q4_AGGREGATOR_PREFIX")
	if q4AggregatorPrefix == "" {
		return aggregator.PartialTopAggregatorConfig{}, fmt.Errorf(errors.ConfigSetupError, "Q4_AGGREGATOR_PREFIX")
	}

	q4AggregatorAmount, err := strconv.Atoi(os.Getenv("Q4_AGGREGATOR_AMOUNT"))
	if err != nil {
		return aggregator.PartialTopAggregatorConfig{}, fmt.Errorf(errors.ConfigSetupError, "Q4_AGGREGATOR_AMOUNT")
	}

	vocabularyExtractorAmount := 1
	if amountStr := os.Getenv("VOCABULARY_EXTRACTOR_AMOUNT"); amountStr != "" {
		if val, err := strconv.Atoi(amountStr); err == nil && val > 0 {
			vocabularyExtractorAmount = val
		}
	}

	heartbeatPort := os.Getenv("HEART_BEAT_PORT")
	if heartbeatPort == "" {
		return aggregator.PartialTopAggregatorConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEART_BEAT_PORT")
	}

	showHeartbeatLogsStr := os.Getenv("SHOW_HEARTBEAT_LOGS")
	if showHeartbeatLogsStr == "" {
		return aggregator.PartialTopAggregatorConfig{}, fmt.Errorf(errors.ConfigSetupError, "SHOW_HEARTBEAT_LOGS")
	}
	showHeartbeatLogs := showHeartbeatLogsStr == "True"

	persistenceConfig, err := nodeconfig.LoadPersistence()
	if err != nil {
		return aggregator.PartialTopAggregatorConfig{}, err
	}

	return aggregator.PartialTopAggregatorConfig{
		Persistence:                persistenceConfig,
		Id:                         id,
		MomHost:                    momHost,
		MomPort:                    momPort,
		PartialTopAggregatorPrefix: partialTopAggregatorPrefix,
		Q4AggregatorPrefix:         q4AggregatorPrefix,
		Q4AggregatorAmount:         q4AggregatorAmount,
		VocabularyExtractorAmount:  vocabularyExtractorAmount,
		HeartbeatPort:              heartbeatPort,
		ShowHeartbeatLogs:          showHeartbeatLogs,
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
		slog.Error("While initializing Partial Top Aggregator", "err", err)
		return 1
	}
	worker.Run()
	return 0
}

func main() {
	nodeconfig.SetupLogging()
	os.Exit(run())
}
