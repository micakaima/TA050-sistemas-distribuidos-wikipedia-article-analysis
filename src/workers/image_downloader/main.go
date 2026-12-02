package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/workers/image_downloader/image_downloader"
)

func loadConfig() (image_downloader.Config, error) {
	id, err := strconv.Atoi(os.Getenv("ID"))
	if err != nil {
		return image_downloader.Config{}, errors.New("ID environment variable is required and must be a number")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return image_downloader.Config{}, errors.New("MOM_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return image_downloader.Config{}, errors.New("MOM_HOST environment variable is required")
	}

	imageDownloaderPrefix := os.Getenv("IMAGE_DOWNLOADER_PREFIX")
	if imageDownloaderPrefix == "" {
		return image_downloader.Config{}, errors.New("IMAGE_DOWNLOADER_PREFIX environment variable is required")
	}

	q2AggregatorPrefix := os.Getenv("Q2_AGGREGATOR_PREFIX")
	if q2AggregatorPrefix == "" {
		return image_downloader.Config{}, errors.New("Q2_AGGREGATOR_PREFIX environment variable is required")
	}

	q2AggregatorAmount, err := strconv.Atoi(os.Getenv("Q2_AGGREGATOR_AMOUNT"))
	if err != nil {
		return image_downloader.Config{}, errors.New("Q2_AGGREGATOR_AMOUNT environment variable is required and must be a number")
	}

	bioFilterAmount, err := strconv.Atoi(os.Getenv("BIO_FILTER_AMOUNT"))
	if err != nil {
		return image_downloader.Config{}, errors.New("BIO_FILTER_AMOUNT environment variable is required and must be a number")
	}

	maxDownloadRetries, err := strconv.Atoi(os.Getenv("MAX_DOWNLOAD_RETRIES"))
	if err != nil || maxDownloadRetries <= 0 {
		return image_downloader.Config{}, errors.New("MAX_DOWNLOAD_RETRIES environment variable is required and must be a positive number")
	}

	clientTimeout, err := strconv.Atoi(os.Getenv("CLIENT_TIMEOUT"))
	if err != nil {
		return image_downloader.Config{}, errors.New("CLIENT_TIMEOUT environment variable is required and must be a number")
	}

	userAgent := os.Getenv("USER_AGENT")
	if userAgent == "" {
		return image_downloader.Config{}, errors.New("USER_AGENT environment variable is required")
	}

	timeLimit, err := strconv.Atoi(os.Getenv("TIME_LIMIT"))
	if err != nil {
		return image_downloader.Config{}, errors.New("TIME_LIMIT environment variable is required and must be a number")
	}

	storageDir := os.Getenv("STORAGE_DIR")
	if storageDir == "" {
		return image_downloader.Config{}, errors.New("STORAGE_DIR environment variable is required")
	}

	// Opcionales (default true): leer el storage (fallback y pausas) y guardar en el las
	// respuestas definitivas de la API. Son independientes entre si.
	storageRead, err := optionalBool("STORAGE_READ", true)
	if err != nil {
		return image_downloader.Config{}, err
	}
	storageWrite, err := optionalBool("STORAGE_WRITE", true)
	if err != nil {
		return image_downloader.Config{}, err
	}

	heartbeatPort := os.Getenv("HEART_BEAT_PORT")
	if heartbeatPort == "" {
		return image_downloader.Config{}, errors.New("HEART_BEAT_PORT environment variable is required")
	}

	showHeartbeatLogsStr := os.Getenv("SHOW_HEARTBEAT_LOGS")
	if showHeartbeatLogsStr == "" {
		return image_downloader.Config{}, errors.New("SHOW_HEARTBEAT_LOGS environment variable is required")
	}
	showHeartbeatLogs := showHeartbeatLogsStr == "True"

	persistenceConfig, err := nodeconfig.LoadPersistence()
	if err != nil {
		return image_downloader.Config{}, err
	}

	rateLimit, err := loadRateLimitConfig()
	if err != nil {
		return image_downloader.Config{}, err
	}

	return image_downloader.Config{
		Persistence:           persistenceConfig,
		Id:                    id,
		MomHost:               momHost,
		MomPort:               momPort,
		ImageDownloaderPrefix: imageDownloaderPrefix,
		Q2AggregatorPrefix:    q2AggregatorPrefix,
		Q2AggregatorAmount:    q2AggregatorAmount,
		BioFilterAmount:       bioFilterAmount,
		MaxDownloadRetries:    maxDownloadRetries,
		ClientTimeout:         clientTimeout,
		UserAgent:             userAgent,
		TimeLimit:             timeLimit,
		StorageDir:            storageDir,
		StorageRead:           storageRead,
		StorageWrite:          storageWrite,
		HeartbeatPort:         heartbeatPort,
		ShowHeartbeatLogs:     showHeartbeatLogs,
		RateLimit:             rateLimit,
	}, nil
}

func optionalBool(name string, def bool) (bool, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return def, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean (true/false)", name)
	}
	return value, nil
}

func requiredInt(name string) (int, error) {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		return 0, fmt.Errorf("%s environment variable is required and must be a number", name)
	}
	return value, nil
}

func loadRateLimitConfig() (image_downloader.RateLimitConfig, error) {
	var cfg image_downloader.RateLimitConfig
	cfg.ElectionPort = os.Getenv("ELECTION_PORT")
	cfg.RatePort = os.Getenv("RATE_COORD_PORT")
	if cfg.ElectionPort == "" || cfg.RatePort == "" {
		return cfg, errors.New("ELECTION_PORT and RATE_COORD_PORT environment variables are required")
	}
	ints := []struct {
		name string
		dst  *int
	}{
		{"IMAGE_DOWNLOADER_AMOUNT", &cfg.DownloaderAmount},
		{"CONNECTION_ATTEMPTS", &cfg.ConnectionAttempts},
		{"CONNECTION_ATTEMPTS_DELAY_MS", &cfg.ConnectionAttemptsDelayMs},
		{"ELECTION_TIMEOUT_SEC", &cfg.ElectionTimeoutSec},
		{"COORDINATOR_TIMEOUT_SEC", &cfg.CoordinatorTimeoutSec},
		{"INITIAL_WAIT_TIME_SEC", &cfg.InitialWaitTimeSec},
		{"RL_HEARTBEAT_MS", &cfg.HeartbeatMs},
		{"RL_LEADER_TIMEOUT_MS", &cfg.LeaderTimeoutMs},
		{"RL_SYNC_WINDOW_MS", &cfg.SyncWindowMs},
		{"RL_MAX_PAUSE_SEC", &cfg.MaxPauseSec},
		{"RL_DEFAULT_RETRY_AFTER_SEC", &cfg.DefaultRetryAfterSec},
	}
	for _, entry := range ints {
		value, err := requiredInt(entry.name)
		if err != nil {
			return cfg, err
		}
		*entry.dst = value
	}
	if cfg.DownloaderAmount <= 0 {
		return cfg, errors.New("IMAGE_DOWNLOADER_AMOUNT must be positive")
	}

	// Opcionales: inyeccion de 429 simulados para pruebas.
	if raw := os.Getenv("SIMULATED_429_PROB"); raw != "" {
		prob, err := strconv.ParseFloat(raw, 64)
		if err != nil || prob < 0 || prob > 1 {
			return cfg, errors.New("SIMULATED_429_PROB must be a number between 0 and 1")
		}
		cfg.Simulated429Prob = prob
	}
	cfg.Simulated429RetryAfterSec = 5
	if raw := os.Getenv("SIMULATED_RETRY_AFTER_SEC"); raw != "" {
		seconds, err := strconv.Atoi(raw)
		if err != nil || seconds <= 0 {
			return cfg, errors.New("SIMULATED_RETRY_AFTER_SEC must be a positive number")
		}
		cfg.Simulated429RetryAfterSec = seconds
	}
	return cfg, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}
	worker, err := image_downloader.New(config)
	if err != nil {
		slog.Error("While initializing Image Downloader", "err", err)
		return 1
	}
	worker.Run()
	return 0
}

func main() {
	nodeconfig.SetupLogging()
	os.Exit(run())
}
