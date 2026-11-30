package gateway

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"

	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/persistence"
)

const activeClientsFileName = "active_clients.log"

const (
	clientStarted byte = 1
	clientEnded   byte = 2
)

// activeClients persiste qué clientes atiende el gateway. Si el gateway cae, al reiniciar
// sabe a qué clientes dejó a medias y les publica el Abort para que los workers borren su
// estado. Cada registro es [op u8][client_id u64] dentro del formato con CRC del WAL.
type activeClients struct {
	mu  sync.Mutex
	wal *persistence.WAL
}

// loadActiveClients recupera el log y devuelve los clientes que quedaron abiertos. Reescribe
// el archivo dejando solo esos clientes: descarta los pares cerrados y una cola corrupta.
func loadActiveClients(dir string, fsync bool) (*activeClients, []uint64, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, nil, err
	}
	path := filepath.Join(dir, activeClientsFileName)

	open := map[uint64]struct{}{}
	_, err := persistence.ScanFile(path, func(payload []byte) error {
		offset := 0
		op, err := protocol.ReadByteFromBytes(payload, &offset)
		if err != nil {
			return err
		}
		clientID, err := protocol.ReadUint64FromBytes(payload, &offset)
		if err != nil {
			return err
		}
		switch op {
		case clientStarted:
			open[clientID] = struct{}{}
		case clientEnded:
			delete(open, clientID)
		default:
			return errors.New("unknown active client record")
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}

	pending := make([]uint64, 0, len(open))
	for clientID := range open {
		pending = append(pending, clientID)
	}
	slices.Sort(pending)

	var compacted []byte
	for _, clientID := range pending {
		compacted = append(compacted, persistence.EncodeRecord(encodeActiveRecord(clientStarted, clientID))...)
	}
	if err := persistence.WriteAtomic(path, compacted, fsync); err != nil {
		return nil, nil, err
	}
	wal, err := persistence.OpenWAL(path, fsync, nil)
	if err != nil {
		return nil, nil, err
	}
	return &activeClients{wal: wal}, pending, nil
}

func encodeActiveRecord(op byte, clientID uint64) []byte {
	return append([]byte{op}, protocol.SerializeUint64(clientID)...)
}

// Started se registra antes de reenviar cualquier dato del cliente al pipeline.
func (a *activeClients) Started(clientID uint64) error {
	return a.append(clientStarted, clientID)
}

// Ended se registra cuando el cliente recibió todo o cuando ya se publicó su Abort.
func (a *activeClients) Ended(clientID uint64) error {
	return a.append(clientEnded, clientID)
}

func (a *activeClients) append(op byte, clientID uint64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.wal.Append(encodeActiveRecord(op, clientID))
}

func (a *activeClients) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.wal.Close()
}
