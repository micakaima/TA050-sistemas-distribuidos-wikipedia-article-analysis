package main

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	errors "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	ysplitter "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/workers/year_splitter/year_splitter"
)

func loadConfig() (ysplitter.YearSplitterConfig, error) {
	id, err := strconv.Atoi(os.Getenv("ID"))
	if err != nil {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "ID")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "MOM_HOST")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "MOM_PORT")
	}

	inputQueue := os.Getenv("INPUT_QUEUE")
	if inputQueue == "" {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "INPUT_QUEUE")
	}

	yearSplitterPrefix := os.Getenv("YEAR_SPLITTER_PREFIX")
	if yearSplitterPrefix == "" {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "YEAR_SPLITTER_PREFIX")
	}

	vocabularyExtractorAmount, err := strconv.Atoi(os.Getenv("VOCABULARY_EXTRACTOR_AMOUNT"))
	if err != nil {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "VOCABULARY_EXTRACTOR_AMOUNT")
	}

	oldArticlesAveragerAmount, err := strconv.Atoi(os.Getenv("OLD_ARTICLES_AVERAGER_AMOUNT"))
	if err != nil {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "OLD_ARTICLES_AVERAGER_AMOUNT")
	}

	oldArticlesAveragerPrefix := os.Getenv("OLD_ARTICLES_AVERAGER_PREFIX")
	if oldArticlesAveragerPrefix == "" {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "OLD_ARTICLES_AVERAGER_PREFIX")
	}

	aboveAverageFilterAmount, err := strconv.Atoi(os.Getenv("ABOVE_AVERAGE_FILTER_AMOUNT"))
	if err != nil {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "ABOVE_AVERAGE_FILTER_AMOUNT")
	}

	aboveAverageFilterPrefix := os.Getenv("ABOVE_AVERAGE_FILTER_PREFIX_DATA")
	if aboveAverageFilterPrefix == "" {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "ABOVE_AVERAGE_FILTER_PREFIX_DATA")
	}

	heartbeatPort := os.Getenv("HEART_BEAT_PORT")
	if heartbeatPort == "" {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "HEART_BEAT_PORT")
	}

	showHeartbeatLogsStr := os.Getenv("SHOW_HEARTBEAT_LOGS")
	if showHeartbeatLogsStr == "" {
		return ysplitter.YearSplitterConfig{}, fmt.Errorf(errors.ConfigSetupError, "SHOW_HEARTBEAT_LOGS")
	}
	showHeartbeatLogs := showHeartbeatLogsStr == "True"

	persistenceConfig, err := nodeconfig.LoadPersistence()
	if err != nil {
		return ysplitter.YearSplitterConfig{}, err
	}

	return ysplitter.YearSplitterConfig{
		Persistence:               persistenceConfig,
		Id:                        id,
		MomHost:                   momHost,
		MomPort:                   momPort,
		InputQueue:                inputQueue,
		YearSplitterPrefix:        yearSplitterPrefix,
		VocabularyExtractorAmount: vocabularyExtractorAmount,
		OldArticlesAveragerAmount: oldArticlesAveragerAmount,
		OldArticlesAveragerPrefix: oldArticlesAveragerPrefix,
		AboveAverageFilterAmount:  aboveAverageFilterAmount,
		AboveAverageFilterPrefix:  aboveAverageFilterPrefix,
		HeartbeatPort:             heartbeatPort,
		ShowHeartbeatLogs:         showHeartbeatLogs,
	}, nil

}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}
	worker, err := ysplitter.New(config)
	if err != nil {
		slog.Error("While initializing Year Splitter", "err", err)
		return 1
	}
	worker.Run()
	return 0
}

func main() {
	nodeconfig.SetupLogging()
	os.Exit(run())
}
