package image_downloader

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

const (
	imageFileExt    = ".img"
	notFoundFileExt = ".noimage"
	tmpFileMarker   = ".tmp-"
	orphanTmpAge    = time.Minute
)

type StoredKind int

const (
	StoredNone StoredKind = iota
	StoredImage
	StoredNotFound
)

type ImageStorage struct {
	dir   string
	read  bool
	write bool
}

// read habilita Load (fallback y lectura durante pausas); write habilita los Save.
func NewImageStorage(dir string, read, write bool) (*ImageStorage, error) {
	if dir == "" {
		return nil, fmt.Errorf("%s Storage directory is required", InternalErrorPrefix)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("%s failed to prepare storage dir %s: %w", InternalErrorPrefix, dir, err)
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%s invalid storage directory %s", InternalErrorPrefix, dir)
	}
	s := &ImageStorage{dir: dir, read: read, write: write}
	s.removeOrphanTmps()
	slog.Info("Image storage configured", "dir", dir, "read", read, "write", write)
	return s, nil
}

func (s *ImageStorage) basePath(imageURL string) string {
	return filepath.Join(s.dir, fmt.Sprintf("%016x", utils.HashString(imageURL)))
}

func (s *ImageStorage) Load(imageURL string) ([]byte, StoredKind) {
	if !s.read {
		return nil, StoredNone
	}
	base := s.basePath(imageURL)
	if data, err := os.ReadFile(base + imageFileExt); err == nil && len(data) > 0 {
		return data, StoredImage
	}
	if _, err := os.Stat(base + notFoundFileExt); err == nil {
		return nil, StoredNotFound
	}
	return nil, StoredNone
}

func (s *ImageStorage) SaveImage(imageURL string, data []byte) {
	if len(data) == 0 {
		return
	}
	s.save(s.basePath(imageURL)+imageFileExt, data)
}

func (s *ImageStorage) SaveNotFound(imageURL string) {
	s.save(s.basePath(imageURL)+notFoundFileExt, []byte(Error404Error))
}

func (s *ImageStorage) save(target string, data []byte) {
	if !s.write {
		return
	}
	if _, err := os.Stat(target); err == nil {
		return
	}
	if err := writeFileAtomic(target, data); err != nil {
		slog.Warn("Failed to save image in storage", "file", filepath.Base(target), "err", err)
	}
}

func writeFileAtomic(target string, data []byte) error {
	tmp := fmt.Sprintf("%s%s%d-%d", target, tmpFileMarker, os.Getpid(), time.Now().UnixNano())
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp, target)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if dir, err := os.Open(filepath.Dir(target)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

func (s *ImageStorage) removeOrphanTmps() {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		slog.Warn("Failed to list storage dir", "dir", s.dir, "err", err)
		return
	}
	removed := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.Contains(entry.Name(), tmpFileMarker) {
			continue
		}
		info, err := entry.Info()
		if err != nil || time.Since(info.ModTime()) < orphanTmpAge {
			continue
		}
		if os.Remove(filepath.Join(s.dir, entry.Name())) == nil {
			removed++
		}
	}
	if removed > 0 {
		slog.Info("Removed orphan tmp files from image storage", "count", removed)
	}
}
