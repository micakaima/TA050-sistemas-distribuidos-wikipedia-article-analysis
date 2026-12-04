package pipeline

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
)

func (h *harness) clientFile(name string) string {
	return filepath.Join(h.node.config.Persistence.StateDir, fmt.Sprintf("client_%d", client), name)
}

func (h *harness) finishedBody() string {
	h.t.Helper()
	data, _ := h.split()
	if len(data) != 1 {
		h.t.Fatalf("expected one result message, got %d", len(data))
	}
	return string(data[0].Body)
}

func TestCompactionReplacesWALWithSnapshot(t *testing.T) {
	dir := t.TempDir()
	h := startCompacting(t, dir, 1, stateAccumulator)
	h.data(senderA, 1, "c")
	h.data(senderB, 7, "a")
	h.data(senderA, 2, "b")
	h.eof(senderA, 2)

	if _, err := os.Stat(h.clientFile("snapshot.bin")); err != nil {
		t.Fatalf("expected a snapshot: %v", err)
	}
	wal, err := os.Stat(h.clientFile("wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	h.node.mu.Lock()
	snapshotSize := h.node.clients[client].snapshotSize
	h.node.mu.Unlock()
	if wal.Size() > snapshotSize {
		t.Errorf("WAL (%d bytes) not compacted below the snapshot (%d bytes)", wal.Size(), snapshotSize)
	}

	restarted := startCompacting(t, dir, 1, stateAccumulator)
	restarted.data(senderA, 2, "b") // reentrega de algo absorbido por el snapshot
	restarted.eof(senderB, 1)
	restarted.expectFinished(1, 1)
	if body := restarted.finishedBody(); body != "abc" {
		t.Errorf("unexpected accumulated body %q", body)
	}
}

func TestCrashBetweenSnapshotAndWALResetIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	h := start(t, dir, 1, stateAccumulator)
	h.data(senderA, 1, "c")
	h.data(senderB, 7, "a")
	h.eof(senderA, 1)
	walBefore, err := os.ReadFile(h.clientFile("wal.log"))
	if err != nil {
		t.Fatal(err)
	}

	// Se escribe el snapshot y se "pierde" el vaciado del WAL: el nodo cae en el medio.
	h.node.mu.Lock()
	h.node.config.Persistence.SnapshotMinBytes = compactAlways
	h.node.compactIfNeededLocked(client)
	h.node.mu.Unlock()
	if err := os.WriteFile(h.clientFile("wal.log"), walBefore, 0o644); err != nil {
		t.Fatal(err)
	}

	restarted := start(t, dir, 1, stateAccumulator)
	restarted.eof(senderB, 1)
	restarted.expectFinished(1, 1)
	if body := restarted.finishedBody(); body != "ac" {
		t.Errorf("WAL entries already in the snapshot were applied twice: %q", body)
	}
}

func TestStatelessNodeCompactsSeenAndSentCounts(t *testing.T) {
	dir := t.TempDir()
	h := startCompacting(t, dir, 1, forwarder)
	h.data(senderA, 1, "x")
	h.data(senderA, 2, "y")
	h.eof(senderB, 0)
	if _, err := os.Stat(h.clientFile("snapshot.bin")); err != nil {
		t.Fatalf("expected a snapshot: %v", err)
	}

	restarted := startCompacting(t, dir, 1, forwarder)
	restarted.data(senderA, 1, "x") // ya visto: no se reenvía
	restarted.eof(senderA, 2)
	// No reenvía nada, pero el EOF anuncia los dos mensajes enviados antes de caer.
	restarted.expectFinished(0, 2)
}

func TestCorruptSnapshotFailsRecovery(t *testing.T) {
	dir := t.TempDir()
	h := startCompacting(t, dir, 1, stateAccumulator)
	h.data(senderA, 1, "c")
	path := h.clientFile("snapshot.bin")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	config := stateAccumulator(nil)
	config.Persistence = h.node.config.Persistence
	if _, err := New(config); err == nil {
		t.Fatal("expected recovery to fail on a corrupt snapshot")
	}
}

func TestRejectedStateUpdateIsNackedAndNotPersisted(t *testing.T) {
	dir := t.TempDir()
	h := start(t, dir, 1, stateAccumulator)
	h.data(senderA, 1, "bad")
	if h.nacked != 1 || h.acked != 0 {
		t.Fatalf("acked=%d nacked=%d", h.acked, h.nacked)
	}
	h.data(senderA, 2, "a")
	h.eof(senderA, 1)
	h.eof(senderB, 0)
	h.expectFinished(1, 1)
	if body := h.finishedBody(); body != "a" {
		t.Errorf("unexpected accumulated body %q", body)
	}
}

func TestStatefulNodeWithoutLoadStateDoesNotCompact(t *testing.T) {
	withoutSnapshots := func(out *middleware.MockMiddleware) Config {
		config := stateAccumulator(out)
		config.LoadState = nil
		return config
	}
	dir := t.TempDir()
	h := startCompacting(t, dir, 1, withoutSnapshots)
	h.data(senderA, 1, "c")
	h.data(senderB, 7, "a")
	if _, err := os.Stat(h.clientFile("snapshot.bin")); !os.IsNotExist(err) {
		t.Fatalf("expected no snapshot, got err=%v", err)
	}

	restarted := startCompacting(t, dir, 1, withoutSnapshots)
	restarted.eof(senderA, 1)
	restarted.eof(senderB, 1)
	restarted.expectFinished(1, 1)
	if body := restarted.finishedBody(); body != "ac" {
		t.Errorf("unexpected accumulated body %q", body)
	}
}

func TestUndecodableSnapshotKeepsWAL(t *testing.T) {
	loads := 0
	brokenLoad := func(out *middleware.MockMiddleware) Config {
		config := stateAccumulator(out)
		config.LoadState = func(uint64, []byte) (State, error) {
			loads++
			return nil, errors.New("serialization bug")
		}
		return config
	}
	dir := t.TempDir()
	h := startCompacting(t, dir, 1, brokenLoad)
	h.data(senderA, 1, "c")
	h.data(senderB, 7, "a")
	if _, err := os.Stat(h.clientFile("snapshot.bin")); !os.IsNotExist(err) {
		t.Fatalf("an undecodable snapshot was written, err=%v", err)
	}
	if loads != 1 {
		t.Errorf("expected a single verification attempt, got %d", loads)
	}

	restarted := startWith(t, dir, 1, time.Hour, noCompaction, brokenLoad)
	restarted.eof(senderA, 1)
	restarted.eof(senderB, 1)
	restarted.expectFinished(1, 1)
	if body := restarted.finishedBody(); body != "ac" {
		t.Errorf("unexpected accumulated body %q", body)
	}
}

func TestRetainNodeNeverCompacts(t *testing.T) {
	dir := t.TempDir()
	h := startCompacting(t, dir, 1, accumulator)
	h.data(senderA, 1, "c")
	h.data(senderB, 7, "a")
	if _, err := os.Stat(h.clientFile("snapshot.bin")); !os.IsNotExist(err) {
		t.Fatalf("a Retain node wrote a snapshot, err=%v", err)
	}

	restarted := startCompacting(t, dir, 1, accumulator)
	restarted.eof(senderA, 1)
	restarted.eof(senderB, 1)
	restarted.expectFinished(1, 1)
	if body := restarted.finishedBody(); body != "ac" {
		t.Errorf("Finish did not read the retained bodies from disk: %q", body)
	}
}
