package persistence

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const clientDirPrefix = "client_"
const walFileName = "wal.log"

// ClientStore guarda un WAL por cliente en <dir>/client_<id>/wal.log.
// No es seguro para uso concurrente.
type ClientStore struct {
	dir   string
	fsync bool
	wals  map[uint64]*WAL
}

func NewClientStore(dir string, fsync bool) (*ClientStore, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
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

// Clients devuelve los clientes que tienen estado en disco.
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

// Recover abre el WAL del cliente, truncando la cola corrupta, y entrega sus entradas a fn.
func (s *ClientStore) Recover(clientID uint64, fn func(Entry)) error {
	s.closeWAL(clientID)
	_, err := s.open(clientID, entryScanner(func(e Entry) error {
		fn(e)
		return nil
	}))
	return err
}

// Replay lee las entradas persistidas del cliente sin modificar el archivo.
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

// Append agrega un registro al WAL del cliente.
func (s *ClientStore) Append(clientID uint64, payload []byte) error {
	wal, ok := s.wals[clientID]
	if !ok {
		var err error
		if wal, err = s.open(clientID, nil); err != nil {
			return err
		}
	}
	return wal.Append(payload)
}

func (s *ClientStore) open(clientID uint64, fn func([]byte) error) (*WAL, error) {
	if err := os.MkdirAll(s.clientDir(clientID), 0755); err != nil {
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

// Delete borra todo el estado en disco del cliente.
func (s *ClientStore) Delete(clientID uint64) error {
	s.closeWAL(clientID)
	return os.RemoveAll(s.clientDir(clientID))
}

// Close cierra los archivos abiertos sin borrar nada.
func (s *ClientStore) Close() {
	for clientID := range s.wals {
		s.closeWAL(clientID)
	}
}
