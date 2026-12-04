package persistence

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func readAll(t *testing.T, path string) [][]byte {
	t.Helper()
	var records [][]byte
	wal, err := OpenWAL(path, false, func(p []byte) error {
		records = append(records, bytes.Clone(p))
		return nil
	})
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	wal.Close()
	return records
}

func writeRecords(t *testing.T, path string, payloads ...string) {
	t.Helper()
	wal, err := OpenWAL(path, true, nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer wal.Close()
	for _, p := range payloads {
		if err := wal.Append([]byte(p)); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
}

func TestWALRoundtrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	writeRecords(t, path, "uno", "dos", "tres")
	got := readAll(t, path)
	if len(got) != 3 || string(got[0]) != "uno" || string(got[2]) != "tres" {
		t.Errorf("unexpected records: %q", got)
	}
}

func TestWALTruncatesAtEveryPartialOffset(t *testing.T) {
	dir := t.TempDir()
	full := filepath.Join(dir, "full.log")
	writeRecords(t, full, "primero", "segundo", "ultimo-registro")
	data, err := os.ReadFile(full)
	if err != nil {
		t.Fatal(err)
	}
	lastStart := len(data) - recordHeaderSize - len("ultimo-registro")

	for cut := lastStart; cut < len(data); cut++ {
		path := filepath.Join(dir, "cut.log")
		if err := os.WriteFile(path, data[:cut], 0644); err != nil {
			t.Fatal(err)
		}
		if got := readAll(t, path); len(got) != 2 {
			t.Fatalf("cut at %d: expected 2 records, got %d", cut, len(got))
		}
		info, _ := os.Stat(path)
		if info.Size() != int64(lastStart) {
			t.Fatalf("cut at %d: file not truncated, size %d != %d", cut, info.Size(), lastStart)
		}
		// Tras truncar, se puede seguir agregando.
		writeRecords(t, path, "nuevo")
		if got := readAll(t, path); len(got) != 3 || string(got[2]) != "nuevo" {
			t.Fatalf("cut at %d: append after truncate failed: %q", cut, got)
		}
		os.Remove(path)
	}
}

func TestWALDetectsFlippedByte(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	writeRecords(t, path, "primero", "segundo")
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xFF
	os.WriteFile(path, data, 0644)

	if got := readAll(t, path); len(got) != 1 || string(got[0]) != "primero" {
		t.Errorf("expected only the first record, got %q", got)
	}
}

func TestEntriesRoundtrip(t *testing.T) {
	entries := []Entry{
		{Type: DataEntry, Sender: 0x0201, MsgID: 1 << 60, Code: 7, Delta: []byte("delta"), Sent: []string{"a_0", "b_1"}},
		{Type: DataEntry, Sender: 3, MsgID: 4, Delta: []byte{}},
		{Type: EOFEntry, Sender: 5, Count: 42},
	}
	var payload []byte
	for _, e := range entries {
		payload = AppendEntry(payload, e)
	}
	got, err := DecodeEntries(payload)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, entries) {
		t.Errorf("got %+v, want %+v", got, entries)
	}
}

func TestClientStoreRecoverAndDelete(t *testing.T) {
	dir := t.TempDir()
	store, err := NewClientStore(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	payload := AppendEntry(nil, Entry{Type: EOFEntry, Sender: 1, Count: 2})
	if err := store.Append(99, payload); err != nil {
		t.Fatal(err)
	}
	store.Close()

	recovered, _ := NewClientStore(dir, false)
	clients, err := recovered.Clients()
	if err != nil || len(clients) != 1 || clients[0] != 99 {
		t.Fatalf("unexpected clients %v (err %v)", clients, err)
	}
	var got []Entry
	noSnapshot := func([]byte) error { t.Error("unexpected snapshot"); return nil }
	if err := recovered.Recover(99, noSnapshot, func(e Entry) error { got = append(got, e); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Count != 2 {
		t.Errorf("unexpected entries %+v", got)
	}
	if err := recovered.Delete(99); err != nil {
		t.Fatal(err)
	}
	if clients, _ := recovered.Clients(); len(clients) != 0 {
		t.Errorf("expected no clients after delete, got %v", clients)
	}
}

func TestCommitterAcksOnlyAfterWriting(t *testing.T) {
	store, _ := NewClientStore(t.TempDir(), false)
	committer := NewCommitter(store, 3, func(err error) { t.Fatal(err) })

	persisted := func() int {
		n := 0
		store.Replay(1, func(Entry) error { n++; return nil })
		return n
	}
	acked := 0
	ack := func() {
		if persisted() == 0 {
			t.Error("ack before the state was written")
		}
		acked++
	}

	for i := range 2 {
		committer.Stage(1, &Entry{Type: DataEntry, MsgID: uint64(i)}, ack)
	}
	if acked != 0 || persisted() != 0 {
		t.Fatalf("flushed before reaching the batch size: acked=%d persisted=%d", acked, persisted())
	}
	committer.Stage(1, &Entry{Type: DataEntry, MsgID: 2}, ack)
	if acked != 3 || persisted() != 3 {
		t.Errorf("expected flush by batch size: acked=%d persisted=%d", acked, persisted())
	}
}

func TestTombstonesSurviveRestartAndExpire(t *testing.T) {
	dir := t.TempDir()
	tombs, err := LoadTombstones(dir, false, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := tombs.Add(7); err != nil {
		t.Fatal(err)
	}
	tombs.Close()

	reloaded, _ := LoadTombstones(dir, false, time.Hour)
	if !reloaded.Has(7) || reloaded.Has(8) {
		t.Error("tombstone not recovered")
	}
	reloaded.Close()

	time.Sleep(5 * time.Millisecond)
	expired, _ := LoadTombstones(dir, false, time.Millisecond)
	if expired.Has(7) {
		t.Error("expired tombstone was not pruned")
	}
	expired.Close()
}

func TestCheckpointReplacesWALWithSnapshot(t *testing.T) {
	dir := t.TempDir()
	store, _ := NewClientStore(dir, false)
	entry := AppendEntry(nil, Entry{Type: DataEntry, Sender: 1, MsgID: 1, Delta: []byte("x")})
	for range 3 {
		if err := store.Append(5, entry); err != nil {
			t.Fatal(err)
		}
	}
	if store.WALSize(5) == 0 {
		t.Fatal("WAL size not tracked")
	}
	if err := store.Checkpoint(5, []byte("estado")); err != nil {
		t.Fatal(err)
	}
	if store.WALSize(5) != 0 {
		t.Fatalf("WAL not reset: %d bytes", store.WALSize(5))
	}
	if err := store.Append(5, entry); err != nil {
		t.Fatal(err)
	}
	store.Close()

	recovered, _ := NewClientStore(dir, false)
	var snapshot string
	entries := 0
	err := recovered.Recover(5,
		func(data []byte) error { snapshot = string(data); return nil },
		func(Entry) error { entries++; return nil })
	if err != nil || snapshot != "estado" || entries != 1 {
		t.Errorf("snapshot=%q entries=%d err=%v", snapshot, entries, err)
	}
	recovered.Close()
}

func TestCorruptSnapshotIsReported(t *testing.T) {
	dir := t.TempDir()
	store, _ := NewClientStore(dir, false)
	if err := store.Checkpoint(5, []byte("estado")); err != nil {
		t.Fatal(err)
	}
	store.Close()
	path := filepath.Join(dir, "client_5", snapshotFileName)
	data, _ := os.ReadFile(path)
	for _, corrupt := range [][]byte{data[:len(data)-1], append(bytes.Clone(data[:len(data)-1]), data[len(data)-1]^0xFF)} {
		os.WriteFile(path, corrupt, 0o644)
		recovered, _ := NewClientStore(dir, false)
		if err := recovered.Recover(5, func([]byte) error { return nil }, nil); err == nil {
			t.Errorf("corrupt snapshot (%d bytes) accepted", len(corrupt))
		}
		recovered.Close()
	}
}

func TestTombstonesArePrunedWhileRunning(t *testing.T) {
	dir := t.TempDir()
	tombs, err := LoadTombstones(dir, false, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tombs.now = func() time.Time { return now }
	tombs.Add(1)
	tombs.Add(2)
	if err := tombs.Prune(); err != nil || tombs.Len() != 2 {
		t.Fatalf("pruned live tombstones: len=%d err=%v", tombs.Len(), err)
	}

	now = now.Add(90 * time.Minute)
	tombs.Add(3)
	if err := tombs.Prune(); err != nil {
		t.Fatal(err)
	}
	if tombs.Has(1) || tombs.Has(2) || !tombs.Has(3) || tombs.Len() != 1 {
		t.Errorf("unexpected tombstones after prune: len=%d", tombs.Len())
	}
	if err := tombs.Add(4); err != nil {
		t.Fatal(err)
	}
	tombs.Close()

	if records := readAll(t, filepath.Join(dir, tombstonesFileName)); len(records) != 2 {
		t.Errorf("expected only the 2 live tombstones on disk, got %d", len(records))
	}
	reloaded, _ := LoadTombstones(dir, false, time.Hour)
	if reloaded.Has(1) || !reloaded.Has(3) || !reloaded.Has(4) {
		t.Error("pruned file not recovered correctly")
	}
	reloaded.Close()
}
