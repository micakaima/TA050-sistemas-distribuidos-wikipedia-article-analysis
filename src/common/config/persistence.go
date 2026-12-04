// Package config centraliza la lectura de las variables de entorno comunes a los nodos.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

const (
	defaultPrefetch          = 10
	defaultCommitBatchSize   = 10
	defaultCommitIntervalMs  = 100
	defaultStateDir          = "/app/state"
	defaultTombstoneTTLSec   = 600
	defaultSnapshotMinBytes  = 4 << 20
	defaultDuplicateSendProb = 0.0
)

// Persistence agrupa los parámetros de consumo, persistencia y group commit.
type Persistence struct {
	Prefetch          int
	CommitBatchSize   int
	CommitInterval    time.Duration
	Fsync             bool
	StateDir          string
	TombstoneTTL      time.Duration
	SnapshotMinBytes  int64
	DuplicateSendProb float64
	TraceMessages     bool
}

func LoadPersistence() (Persistence, error) {
	prefetch, err := intEnv("PREFETCH_COUNT", defaultPrefetch)
	if err != nil {
		return Persistence{}, err
	}
	batchSize, err := intEnv("COMMIT_BATCH_SIZE", min(defaultCommitBatchSize, prefetch))
	if err != nil {
		return Persistence{}, err
	}
	intervalMs, err := intEnv("COMMIT_INTERVAL_MS", defaultCommitIntervalMs)
	if err != nil {
		return Persistence{}, err
	}
	ttlSec, err := intEnv("TOMBSTONE_TTL_SEC", defaultTombstoneTTLSec)
	if err != nil {
		return Persistence{}, err
	}
	snapshotMinBytes, err := intEnv("SNAPSHOT_MIN_BYTES", defaultSnapshotMinBytes)
	if err != nil {
		return Persistence{}, err
	}

	fsync := true
	if value := os.Getenv("FSYNC_ENABLED"); value != "" {
		if fsync, err = strconv.ParseBool(value); err != nil {
			return Persistence{}, fmt.Errorf("FSYNC_ENABLED must be a boolean: %w", err)
		}
	}

	duplicateProb := defaultDuplicateSendProb
	if value := os.Getenv("DUPLICATE_SEND_PROB"); value != "" {
		if duplicateProb, err = strconv.ParseFloat(value, 64); err != nil {
			return Persistence{}, fmt.Errorf("DUPLICATE_SEND_PROB must be a number: %w", err)
		}
	}

	trace := false
	if value := os.Getenv("TRACE_MESSAGES"); value != "" {
		if trace, err = strconv.ParseBool(value); err != nil {
			return Persistence{}, fmt.Errorf("TRACE_MESSAGES must be a boolean: %w", err)
		}
	}

	stateDir := os.Getenv("STATE_DIR")
	if stateDir == "" {
		stateDir = defaultStateDir
	}

	if prefetch < 1 {
		return Persistence{}, fmt.Errorf("PREFETCH_COUNT must be >= 1, got %d", prefetch)
	}
	// Con X > prefetch el broker deja de entregar antes de completar el grupo.
	if batchSize < 1 || batchSize > prefetch {
		return Persistence{}, fmt.Errorf("COMMIT_BATCH_SIZE must be in [1, PREFETCH_COUNT=%d], got %d", prefetch, batchSize)
	}
	if intervalMs < 1 {
		return Persistence{}, fmt.Errorf("COMMIT_INTERVAL_MS must be >= 1, got %d", intervalMs)
	}
	if snapshotMinBytes < 1 {
		return Persistence{}, fmt.Errorf("SNAPSHOT_MIN_BYTES must be >= 1, got %d", snapshotMinBytes)
	}
	if duplicateProb < 0 || duplicateProb > 1 {
		return Persistence{}, fmt.Errorf("DUPLICATE_SEND_PROB must be in [0, 1], got %v", duplicateProb)
	}

	return Persistence{
		Prefetch:          prefetch,
		CommitBatchSize:   batchSize,
		CommitInterval:    time.Duration(intervalMs) * time.Millisecond,
		Fsync:             fsync,
		StateDir:          stateDir,
		TombstoneTTL:      time.Duration(ttlSec) * time.Second,
		SnapshotMinBytes:  int64(snapshotMinBytes),
		DuplicateSendProb: duplicateProb,
		TraceMessages:     trace,
	}, nil
}

func intEnv(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%s must be a number: %w", name, err)
	}
	return parsed, nil
}
