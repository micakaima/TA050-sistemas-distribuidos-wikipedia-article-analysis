package logic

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
	// Un .tmp mas viejo que esto se considera huerfano (un nodo murio antes del rename). El margen
	// evita borrar el .tmp que otra replica esta escribiendo en el volumen compartido.
	orphanTmpAge = time.Minute
)

// StoredKind indica que encontro el storage para una ImageURL.
type StoredKind int

const (
	StoredNone     StoredKind = iota // no hay nada guardado
	StoredImage                      // hay bytes de la imagen (la API respondio 200)
	StoredNotFound                   // la API respondio 404 para esa URL
)

// ImageStorage guarda en disco las respuestas definitivas de la API (200 y 404) por ImageURL.
// Es una cache global compartida entre clientes y replicas: solo guarda lo que la API devolvio,
// por lo que servir desde aca no cambia el resultado de Q2.
// Cada archivo se escribe a un .tmp y se publica con rename: un corte abrupto deja a lo sumo un
// .tmp huerfano, nunca un archivo truncado con el nombre final.
type ImageStorage struct {
	dir   string
	read  bool
	write bool
}

// read habilita Load (fallback y lectura durante pausas); write habilita los Save.
// Son independientes: con read=false el storage se ignora al resolver imagenes.
func NewImageStorage(dir string, read, write bool) (*ImageStorage, error) {
	if dir == "" {
		return nil, fmt.Errorf("%s Storage directory is required", InternalErrorPrefix)
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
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

// Load busca la respuesta guardada para imageURL. Una imagen vacia se ignora (no es valida).
// Con la lectura deshabilitada siempre devuelve StoredNone.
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

// SaveImage guarda los bytes que devolvio la API. Si la escritura esta deshabilitada no hace nada.
func (s *ImageStorage) SaveImage(imageURL string, data []byte) {
	if len(data) == 0 {
		return
	}
	s.save(s.basePath(imageURL)+imageFileExt, data)
}

// SaveNotFound guarda que la API respondio 404 para imageURL.
func (s *ImageStorage) SaveNotFound(imageURL string) {
	s.save(s.basePath(imageURL)+notFoundFileExt, []byte(Error404Error))
}

// Un fallo al escribir solo se loguea: el storage es una mejora y no debe frenar la descarga.
func (s *ImageStorage) save(target string, data []byte) {
	if !s.write {
		return
	}
	if _, err := os.Stat(target); err == nil {
		return // ya guardado (por este nodo o por otra replica)
	}
	if err := writeFileAtomic(target, data); err != nil {
		slog.Warn("Failed to save image in storage", "file", filepath.Base(target), "err", err)
	}
}

func writeFileAtomic(target string, data []byte) error {
	tmp := fmt.Sprintf("%s%s%d-%d", target, tmpFileMarker, os.Getpid(), time.Now().UnixNano())
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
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
