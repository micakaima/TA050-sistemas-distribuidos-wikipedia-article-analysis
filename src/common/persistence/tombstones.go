package persistence

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

const tombstonesFileName = "finished.log"

// Tombstones recuerda los clientes ya terminados, para descartar sus mensajes tardíos.
// No es seguro para uso concurrente.
type Tombstones struct {
	path     string
	fsync    bool
	ttl      time.Duration
	now      func() time.Time
	wal      *WAL
	finished map[uint64]int64
}

func LoadTombstones(dir string, fsync bool, ttl time.Duration) (*Tombstones, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	t := &Tombstones{
		path:     filepath.Join(dir, tombstonesFileName),
		fsync:    fsync,
		ttl:      ttl,
		now:      time.Now,
		finished: map[uint64]int64{},
	}
	_, err := ScanFile(t.path, func(payload []byte) error {
		offset := 0
		clientID, err := protocol.ReadUint64FromBytes(payload, &offset)
		if err != nil {
			return err
		}
		finishedAt, err := protocol.ReadInt64FromBytes(payload, &offset)
		if err != nil {
			return err
		}
		t.finished[clientID] = max(t.finished[clientID], finishedAt)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := t.rewrite(t.expired()); err != nil {
		return nil, err
	}
	return t, nil
}

func encodeTombstone(clientID uint64, finishedAt int64) []byte {
	payload := protocol.SerializeUint64(clientID)
	return append(payload, protocol.SerializeInt64(finishedAt)...)
}

func (t *Tombstones) Add(clientID uint64) error {
	if t.wal == nil {
		return errors.New("tombstones file is not open")
	}
	finishedAt := t.now().UnixMilli()
	if err := t.wal.Append(encodeTombstone(clientID, finishedAt)); err != nil {
		return err
	}
	t.finished[clientID] = finishedAt
	return nil
}

func (t *Tombstones) Has(clientID uint64) bool {
	_, ok := t.finished[clientID]
	return ok
}

func (t *Tombstones) Len() int {
	return len(t.finished)
}

// Prune descarta las tombstones vencidas. Un error deja el WAL cerrado: debe tratarse como fatal.
func (t *Tombstones) Prune() error {
	expired := t.expired()
	if len(expired) == 0 {
		return nil
	}
	return t.rewrite(expired)
}

func (t *Tombstones) expired() []uint64 {
	limit := t.now().Add(-t.ttl).UnixMilli()
	var expired []uint64
	for clientID, finishedAt := range t.finished {
		if finishedAt < limit {
			expired = append(expired, clientID)
		}
	}
	return expired
}

// rewrite reescribe el archivo sin las tombstones de expired y reabre el WAL.
func (t *Tombstones) rewrite(expired []uint64) error {
	alive := maps.Clone(t.finished)
	for _, clientID := range expired {
		delete(alive, clientID)
	}
	var data []byte
	for _, clientID := range slices.Sorted(maps.Keys(alive)) {
		data = append(data, EncodeRecord(encodeTombstone(clientID, alive[clientID]))...)
	}
	if err := WriteAtomic(t.path, data, t.fsync); err != nil {
		return err
	}
	if t.wal != nil {
		_ = t.wal.Close()
		t.wal = nil
	}
	wal, err := OpenWAL(t.path, t.fsync, nil)
	if err != nil {
		return err
	}
	t.wal = wal
	t.finished = alive
	return nil
}

func (t *Tombstones) Close() error {
	if t.wal == nil {
		return nil
	}
	return t.wal.Close()
}
