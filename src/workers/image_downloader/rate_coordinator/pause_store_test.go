package ratecoordinator

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPauseStore_MissingFileMeansNoPause(t *testing.T) {
	if got := NewPauseStore(t.TempDir(), false).Load(); got != 0 {
		t.Fatalf("se esperaba 0, obtenido %d", got)
	}
}

func TestPauseStore_SaveAndLoad(t *testing.T) {
	store := NewPauseStore(t.TempDir(), true)
	if err := store.Save(1_700_000_000_123); err != nil {
		t.Fatal(err)
	}
	if got := store.Load(); got != 1_700_000_000_123 {
		t.Fatalf("obtenido %d", got)
	}
	if err := store.Save(1_700_000_999_999); err != nil {
		t.Fatal(err)
	}
	if got := store.Load(); got != 1_700_000_999_999 {
		t.Fatalf("obtenido %d tras sobrescribir", got)
	}
}

func TestPauseStore_TruncatedFileIsIgnored(t *testing.T) {
	dir := t.TempDir()
	store := NewPauseStore(dir, false)
	if err := store.Save(12345); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, pauseFileName)
	data, _ := os.ReadFile(path)
	if err := os.WriteFile(path, data[:len(data)-3], 0644); err != nil {
		t.Fatal(err)
	}
	if got := store.Load(); got != 0 {
		t.Fatalf("un archivo truncado debe leerse como sin pausa, obtenido %d", got)
	}
}

func TestPauseStore_CorruptCRCIsIgnored(t *testing.T) {
	dir := t.TempDir()
	store := NewPauseStore(dir, false)
	if err := store.Save(12345); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, pauseFileName)
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xFF
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	if got := store.Load(); got != 0 {
		t.Fatalf("un registro con CRC invalido debe leerse como sin pausa, obtenido %d", got)
	}
}
