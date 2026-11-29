package persistence

import (
	"os"
	"path/filepath"
	"time"

	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

const tombstonesFileName = "finished.log"

// Tombstones recuerda los clientes ya terminados, para descartar sus mensajes tardíos.
// No es seguro para uso concurrente.
type Tombstones struct {
	wal      *WAL
	finished map[uint64]struct{}
}

// LoadTombstones recupera <dir>/finished.log y descarta las entradas más viejas que ttl.
func LoadTombstones(dir string, fsync bool, ttl time.Duration) (*Tombstones, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, tombstonesFileName)
	finished := map[uint64]struct{}{}
	var alive []byte
	limit := time.Now().Add(-ttl).UnixMilli()

	_, err := ScanFile(path, func(payload []byte) error {
		offset := 0
		clientID, err := protocol.ReadUint64FromBytes(payload, &offset)
		if err != nil {
			return err
		}
		finishedAt, err := protocol.ReadInt64FromBytes(payload, &offset)
		if err != nil {
			return err
		}
		if finishedAt >= limit {
			finished[clientID] = struct{}{}
			alive = append(alive, EncodeRecord(payload)...)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Reescribir descarta tanto las entradas vencidas como una cola corrupta.
	if err := WriteAtomic(path, alive, fsync); err != nil {
		return nil, err
	}
	wal, err := OpenWAL(path, fsync, nil)
	if err != nil {
		return nil, err
	}
	return &Tombstones{wal: wal, finished: finished}, nil
}

// Add persiste que el cliente terminó.
func (t *Tombstones) Add(clientID uint64) error {
	payload := protocol.SerializeUint64(clientID)
	payload = append(payload, protocol.SerializeInt64(time.Now().UnixMilli())...)
	if err := t.wal.Append(payload); err != nil {
		return err
	}
	t.finished[clientID] = struct{}{}
	return nil
}

func (t *Tombstones) Has(clientID uint64) bool {
	_, ok := t.finished[clientID]
	return ok
}

func (t *Tombstones) Close() error {
	return t.wal.Close()
}
