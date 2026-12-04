package persistence

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	clientDirPrefix  = "client_"
	walFileName      = "wal.log"
	snapshotFileName = "snapshot.bin"
)

// ClientStore guarda por cliente, en <dir>/client_<id>/, un snapshot.bin y un wal.log.
// No es seguro para uso concurrente.
type ClientStore struct {
	dir   string
	fsync bool
	wals  map[uint64]*WAL
}

func NewClientStore(dir string, fsync bool) (*ClientStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &ClientStore{dir: dir, fsync: fsync, wals: map[uint64]*WAL{}}, nil
}

func (s *ClientStore) clientDir(clientID uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("%s%d", clientDirPrefix, clientID))
}

func (s *ClientStore) walPath(clientID uint64) string {
	return filepath.Join(s.clientDir(clientID), walFileName)
}

func (s *ClientStore) snapshotPath(clientID uint64) string {
	return filepath.Join(s.clientDir(clientID), snapshotFileName)
}

func (s *ClientStore) Clients() ([]uint64, error) {
	dirEntries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var clients []uint64
	for _, dirEntry := range dirEntries {
		idStr, ok := strings.CutPrefix(dirEntry.Name(), clientDirPrefix)
		if !ok || !dirEntry.IsDir() {
			continue
		}
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil {
			continue
		}
		clients = append(clients, id)
	}
	return clients, nil
}

func (s *ClientStore) Recover(clientID uint64, onSnapshot func([]byte) error, onEntry func(Entry) error) error {
	s.closeWAL(clientID)
	if err := readSnapshot(s.snapshotPath(clientID), onSnapshot); err != nil {
		return err
	}
	_, err := s.open(clientID, entryScanner(onEntry))
	return err
}

// readSnapshot falla ante un snapshot inválido: descartarlo perdería estado que el WAL ya no tiene.
func readSnapshot(path string, fn func([]byte) error) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	payload, err := DecodeRecord(data)
	if err != nil {
		return fmt.Errorf("corrupt snapshot %s: %w", path, err)
	}
	return fn(payload)
}

func (s *ClientStore) Checkpoint(clientID uint64, snapshot []byte) error {
	wal, err := s.wal(clientID)
	if err != nil {
		return err
	}
	if err := WriteAtomic(s.snapshotPath(clientID), EncodeRecord(snapshot), s.fsync); err != nil {
		return err
	}
	return wal.Reset()
}

// WALSize devuelve los bytes del WAL del cliente posteriores a su último snapshot.
func (s *ClientStore) WALSize(clientID uint64) int64 {
	if wal, ok := s.wals[clientID]; ok {
		return wal.Size()
	}
	return 0
}

func (s *ClientStore) Replay(clientID uint64, fn func(Entry) error) error {
	_, err := ScanFile(s.walPath(clientID), entryScanner(fn))
	return err
}

func entryScanner(fn func(Entry) error) func([]byte) error {
	return func(payload []byte) error {
		entries, err := DecodeEntries(payload)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := fn(entry); err != nil {
				return err
			}
		}
		return nil
	}
}

func (s *ClientStore) Append(clientID uint64, payload []byte) error {
	wal, err := s.wal(clientID)
	if err != nil {
		return err
	}
	return wal.Append(payload)
}

func (s *ClientStore) wal(clientID uint64) (*WAL, error) {
	if wal, ok := s.wals[clientID]; ok {
		return wal, nil
	}
	return s.open(clientID, nil)
}

func (s *ClientStore) open(clientID uint64, fn func([]byte) error) (*WAL, error) {
	if err := os.MkdirAll(s.clientDir(clientID), 0o755); err != nil {
		return nil, err
	}
	if s.fsync {
		if err := syncDir(s.dir); err != nil {
			return nil, err
		}
	}
	wal, err := OpenWAL(s.walPath(clientID), s.fsync, fn)
	if err != nil {
		return nil, err
	}
	s.wals[clientID] = wal
	return wal, nil
}

func (s *ClientStore) closeWAL(clientID uint64) {
	if wal, ok := s.wals[clientID]; ok {
		_ = wal.Close()
		delete(s.wals, clientID)
	}
}

func (s *ClientStore) Delete(clientID uint64) error {
	s.closeWAL(clientID)
	return os.RemoveAll(s.clientDir(clientID))
}

func (s *ClientStore) Close() {
	for clientID := range s.wals {
		s.closeWAL(clientID)
	}
}
