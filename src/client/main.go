package main

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/client/client"
	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
)

const (
	defaultSessionAttempts = 5
	defaultMaxRetryDelayMs = 16000
)

func loadConfig() (client.ClientConfig, error) {
	loadBalancerHost := os.Getenv("LOAD_BALANCER_HOST")
	if loadBalancerHost == "" {
		return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "LOAD_BALANCER_HOST")
	}

	loadBalancerPort := os.Getenv("LOAD_BALANCER_PORT")
	if loadBalancerPort == "" {
		return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "LOAD_BALANCER_PORT")
	}

	inputDir := os.Getenv("INPUT_DIR")
	if inputDir == "" {
		return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "INPUT_DIR")
	}

	outputDir := os.Getenv("OUTPUT_DIR")
	if outputDir == "" {
		return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "OUTPUT_DIR")
	}

	batchSizeInt, err := strconv.Atoi(os.Getenv("BATCH_SIZE"))
	if err != nil {
		return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "BATCH_SIZE")
	}
	batchSize := uint32(batchSizeInt)

	connectionAttempts, err := strconv.Atoi(os.Getenv("CONNECTION_ATTEMPS"))
	if err != nil {
		return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "CONNECTION_ATTEMPS")
	}

	connectionAttemptsDelayMs, err := strconv.Atoi(os.Getenv("CONNECTION_ATTEMPTS_DELAY_MS"))
	if err != nil {
		return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "CONNECTION_ATTEMPTS_DELAY_MS")
	}

	// Opcional: reintentos de la sesión completa ante un corte de conexión.
	sessionAttempts := defaultSessionAttempts
	if value := os.Getenv("SESSION_ATTEMPTS"); value != "" {
		if sessionAttempts, err = strconv.Atoi(value); err != nil {
			return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "SESSION_ATTEMPTS")
		}
	}

	// Opcional: tope del backoff exponencial entre reintentos.
	maxRetryDelayMs := defaultMaxRetryDelayMs
	if value := os.Getenv("MAX_RETRY_DELAY_MS"); value != "" {
		if maxRetryDelayMs, err = strconv.Atoi(value); err != nil {
			return client.ClientConfig{}, fmt.Errorf(client.ConfigSetupError, "MAX_RETRY_DELAY_MS")
		}
	}

	return client.ClientConfig{
		SessionAttempts:           sessionAttempts,
		MaxRetryDelayMs:           maxRetryDelayMs,
		LoadBalancerHost:          loadBalancerHost,
		LoadBalancerPort:          loadBalancerPort,
		InputDir:                  inputDir,
		OutputDir:                 outputDir,
		BatchSize:                 batchSize,
		ConnectionAttempts:        connectionAttempts,
		ConnectionAttemptsDelayMs: connectionAttemptsDelayMs,
	}, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}
	client, err := client.NewClient(config)
	if err != nil {
		slog.Error("While creating new Client")
		return 1
	}

	if err := client.Run(); err != nil {
		slog.Error("Client stopped with error", "err", err)
		return 1
	}

	return 0
}

func main() {
	nodeconfig.SetupLogging()
	os.Exit(run())
}
