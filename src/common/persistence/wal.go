// Package persistence implementa el almacenamiento en disco de los nodos: un log
// append-only con detección de corrupción, un store por cliente, las tombstones de
// clientes terminados y el group commit.
package persistence

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
)

// Formato de cada registro: [largo u32][crc32c u32][payload].
const recordHeaderSize = 8

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func EncodeRecord(payload []byte) []byte {
	record := make([]byte, recordHeaderSize+len(payload))
	binary.BigEndian.PutUint32(record, uint32(len(payload)))
	binary.BigEndian.PutUint32(record[4:], crc32.Checksum(payload, castagnoli))
	copy(record[recordHeaderSize:], payload)
	return record
}

// DecodeRecord valida que data sea un único registro y devuelve su payload.
func DecodeRecord(data []byte) ([]byte, error) {
	if len(data) < recordHeaderSize {
		return nil, fmt.Errorf("record too short: %d bytes", len(data))
	}
	payload := data[recordHeaderSize:]
	if int(binary.BigEndian.Uint32(data)) != len(payload) {
		return nil, fmt.Errorf("record length mismatch: header %d, actual %d", binary.BigEndian.Uint32(data), len(payload))
	}
	if crc32.Checksum(payload, castagnoli) != binary.BigEndian.Uint32(data[4:]) {
		return nil, errors.New("record checksum mismatch")
	}
	return payload, nil
}

func ScanFile(path string, fn func(payload []byte) error) (int64, error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()

	reader := bufio.NewReader(f)
	header := make([]byte, recordHeaderSize)
	var offset int64
	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return offset, nil
			}
			return offset, err
		}
		length := int64(binary.BigEndian.Uint32(header))
		if length == 0 || length > size-offset-recordHeaderSize {
			return offset, nil
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return offset, nil
			}
			return offset, err
		}
		if crc32.Checksum(payload, castagnoli) != binary.BigEndian.Uint32(header[4:]) {
			return offset, nil
		}
		if err := fn(payload); err != nil {
			return offset, err
		}
		offset += recordHeaderSize + length
	}
}

type WAL struct {
	file  *os.File
	fsync bool
	size  int64
}

func OpenWAL(path string, fsync bool, fn func(payload []byte) error) (*WAL, error) {
	if fn == nil {
		fn = func([]byte) error { return nil }
	}
	validOffset, err := ScanFile(path, fn)
	if err != nil {
		return nil, fmt.Errorf("scanning %s: %w", path, err)
	}

	_, statErr := os.Stat(path)
	created := errors.Is(statErr, fs.ErrNotExist)

	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if info.Size() > validOffset {
		slog.Warn("WAL truncado: registro incompleto o corrupto", "file", path, "valid_bytes", validOffset, "discarded_bytes", info.Size()-validOffset)
		if err := file.Truncate(validOffset); err != nil {
			file.Close()
			return nil, err
		}
	}
	if fsync && created {
		if err := syncDir(filepath.Dir(path)); err != nil {
			file.Close()
			return nil, err
		}
	}
	return &WAL{file: file, fsync: fsync, size: validOffset}, nil
}

func (w *WAL) Append(payload []byte) error {
	record := EncodeRecord(payload)
	if _, err := w.file.Write(record); err != nil {
		return err
	}
	w.size += int64(len(record))
	if w.fsync {
		return w.file.Sync()
	}
	return nil
}

func (w *WAL) Size() int64 {
	return w.size
}

func (w *WAL) Reset() error {
	if err := w.file.Truncate(0); err != nil {
		return err
	}
	w.size = 0
	if w.fsync {
		return w.file.Sync()
	}
	return nil
}

func (w *WAL) Close() error {
	return w.file.Close()
}

func WriteAtomic(path string, data []byte, fsync bool) error {
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil && fsync {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if fsync {
		return syncDir(filepath.Dir(path))
	}
	return nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
