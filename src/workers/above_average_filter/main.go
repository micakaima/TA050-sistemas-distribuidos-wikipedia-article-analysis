package main

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	errors "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	abovefilter "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/workers/above_average_filter/above_average_filter"
)

func loadConfig() (abovefilter.AboveAverageFilterConfig, error) {
	id, err := strconv.Atoi(os.Getenv("ID"))
	if err != nil {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "ID")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "MOM_HOST")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "MOM_PORT")
	}

	q5AggregatorPrefix := os.Getenv("Q5_AGGREGATOR_PREFIX")
	if q5AggregatorPrefix == "" {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "Q5_AGGREGATOR_PREFIX")
	}

	q5AggregatorAmount, err := strconv.Atoi(os.Getenv("Q5_AGGREGATOR_AMOUNT"))
	if err != nil {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "Q5_AGGREGATOR_AMOUNT")
	}

	aboveAverageFilterPrefixData := os.Getenv("ABOVE_AVERAGE_FILTER_PREFIX_DATA")
	if aboveAverageFilterPrefixData == "" {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "ABOVE_AVERAGE_FILTER_PREFIX_DATA")
	}

	aboveAverageFilterPrefixAverage := os.Getenv("ABOVE_AVERAGE_FILTER_PREFIX_AVERAGE")
	if aboveAverageFilterPrefixAverage == "" {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "ABOVE_AVERAGE_FILTER_PREFIX_AVERAGE")
	}

	yearSplitterAmount, err := strconv.Atoi(os.Getenv("YEAR_SPLITTER_AMOUNT"))
	if err != nil {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "YEAR_SPLITTER_AMOUNT")
	}

	oldArticlesAveragerAmount, err := strconv.Atoi(os.Getenv("OLD_ARTICLES_AVERAGER_AMOUNT"))
	if err != nil {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "OLD_ARTICLES_AVERAGER_AMOUNT")
	}

	batchSize, err := strconv.Atoi(os.Getenv("BATCH_SIZE"))
	if err != nil {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "BATCH_SIZE")
	}

	heartbeatPort := os.Getenv("HEART_BEAT_PORT")
	if heartbeatPort == "" {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEART_BEAT_PORT")
	}

	showHeartbeatLogsStr := os.Getenv("SHOW_HEARTBEAT_LOGS")
	if showHeartbeatLogsStr == "" {
		return abovefilter.AboveAverageFilterConfig{}, fmt.Errorf(errors.ConfigSetupError, "SHOW_HEARTBEAT_LOGS")
	}
	showHeartbeatLogs := showHeartbeatLogsStr == "True"

	persistenceConfig, err := nodeconfig.LoadPersistence()
	if err != nil {
		return abovefilter.AboveAverageFilterConfig{}, err
	}

	return abovefilter.AboveAverageFilterConfig{
		Persistence:                     persistenceConfig,
		Id:                              id,
		MomHost:                         momHost,
		MomPort:                         momPort,
		Q5AggregatorPrefix:              q5AggregatorPrefix,
		Q5AggregatorAmount:              q5AggregatorAmount,
		AboveAverageFilterPrefixData:    aboveAverageFilterPrefixData,
		AboveAverageFilterPrefixAverage: aboveAverageFilterPrefixAverage,
		YearSplitterAmount:              yearSplitterAmount,
		OldArticlesAveragerAmount:       oldArticlesAveragerAmount,
		BatchSize:                       batchSize,
		HeartbeatPort:                   heartbeatPort,
		ShowHeartbeatLogs:               showHeartbeatLogs,
	}, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}
	worker, err := abovefilter.New(config)
	if err != nil {
		slog.Error("While initializing Above Average Filter", "err", err)
		return 1
	}
	worker.Run()
	return 0
}

func main() {
	nodeconfig.SetupLogging()
	os.Exit(run())
}
