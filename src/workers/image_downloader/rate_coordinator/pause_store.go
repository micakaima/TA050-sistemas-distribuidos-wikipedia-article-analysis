package ratecoordinator

import (
	"log/slog"
	"path/filepath"

	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/persistence"
)

const pauseFileName = "rate_limit_pause"

// Persiste en disco el instante (Unix ms) hasta el cual la API de Wikipedia no debe ser
// consultada. El archivo tiene un unico registro con largo y CRC (el mismo formato que el WAL),
// y se reemplaza de forma atomica: un corte abrupto deja el valor anterior o el nuevo, y un
// archivo corrupto o inexistente se lee como "sin pausa".
type PauseStore struct {
	path  string
	fsync bool
}

func NewPauseStore(stateDir string, fsync bool) *PauseStore {
	return &PauseStore{path: filepath.Join(stateDir, pauseFileName), fsync: fsync}
}

// Devuelve la pausa guardada, o 0 si no hay ninguna o el archivo esta corrupto.
func (s *PauseStore) Load() int64 {
	var untilMs int64
	_, err := persistence.ScanFile(s.path, func(payload []byte) error {
		offset := 0
		value, err := protocol.ReadInt64FromBytes(payload, &offset)
		if err != nil {
			return err
		}
		untilMs = value
		return nil
	})
	if err != nil {
		slog.Warn("RL could not read pause file; ignoring it", "path", s.path, "err", err)
		return 0
	}
	return untilMs
}

func (s *PauseStore) Save(untilMs int64) error {
	record := persistence.EncodeRecord(protocol.SerializeInt64(untilMs))
	return persistence.WriteAtomic(s.path, record, s.fsync)
}
