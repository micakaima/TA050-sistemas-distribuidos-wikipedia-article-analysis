package config

import (
	"testing"
	"time"
)

func TestLoadPersistenceDefaults(t *testing.T) {
	cfg, err := LoadPersistence()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Prefetch != 10 || cfg.CommitBatchSize != 10 || cfg.CommitInterval != 100*time.Millisecond || !cfg.Fsync {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadPersistenceSmallPrefetchAdjustsDefaultBatch(t *testing.T) {
	t.Setenv("PREFETCH_COUNT", "1")
	cfg, err := LoadPersistence()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.CommitBatchSize != 1 {
		t.Errorf("expected batch size 1, got %d", cfg.CommitBatchSize)
	}
}

func TestLoadPersistenceRejectsBatchGreaterThanPrefetch(t *testing.T) {
	t.Setenv("PREFETCH_COUNT", "5")
	t.Setenv("COMMIT_BATCH_SIZE", "6")
	if _, err := LoadPersistence(); err == nil {
		t.Error("expected an error when COMMIT_BATCH_SIZE > PREFETCH_COUNT")
	}
}

func TestLoadPersistenceParsesPythonBooleans(t *testing.T) {
	t.Setenv("FSYNC_ENABLED", "False")
	cfg, err := LoadPersistence()
	if err != nil || cfg.Fsync {
		t.Errorf("expected fsync disabled, got %+v (err %v)", cfg, err)
	}
}

func TestLoadPersistenceSnapshotThreshold(t *testing.T) {
	cfg, err := LoadPersistence()
	if err != nil || cfg.SnapshotMinBytes != 4<<20 {
		t.Errorf("unexpected default snapshot threshold: %d (err %v)", cfg.SnapshotMinBytes, err)
	}
	t.Setenv("SNAPSHOT_MIN_BYTES", "0")
	if _, err := LoadPersistence(); err == nil {
		t.Error("expected an error for SNAPSHOT_MIN_BYTES=0")
	}
}
