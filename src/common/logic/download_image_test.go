package logic

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
)

func newTestDownloader(t *testing.T, storageDir string) *Downloader {
	t.Helper()
	downloader, err := NewDownloader(DownloaderConfig{
		MaxRetries:    1,
		ClientTimeout: 2,
		UserAgent:     "TestAgent",
		TimeLimit:     2,
		StorageDir:    storageDir,
	})
	if err != nil {
		t.Fatalf("Failed to create downloader: %v", err)
	}
	return downloader
}

func assertDownloadedImage(t *testing.T, downloader *Downloader, imageURL string, expectedImg []byte) {
	t.Helper()
	batch := generic.Batch[*messages.ImageCandidate]{
		Items: []*messages.ImageCandidate{
			{
				ArticleID: "99999",
				ImageURL:  imageURL,
				Name:      "Test Article",
				URL:       "https://en.wikipedia.org/wiki/Test",
			},
		},
	}

	res := downloader.DownloadBatch(batch)
	if res.ResultArticles.Len() != 1 {
		t.Fatalf("Expected 1 result, got %d", res.ResultArticles.Len())
	}
	item := res.ResultArticles.Items[0]
	if item.Error != "" {
		t.Errorf("Expected no error, got %s", item.Error)
	}
	if !bytes.Equal(item.ImageBytes, expectedImg) {
		t.Errorf("Image bytes mismatch")
	}
}

func TestDownloadBatch_DirectURL(t *testing.T) {
	expectedImg := []byte("real-image-payload-png")

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(expectedImg)
	}))
	defer ts.Close()

	assertDownloadedImage(t, newTestDownloader(t, t.TempDir()), ts.URL, expectedImg)
}

func TestDownloadBatch_LocalFallback(t *testing.T) {
	expectedImg := []byte("fallback-payload")

	ts := httptest.NewServer(http.NotFoundHandler())
	defer ts.Close()

	storageDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(storageDir, "99999.bin"), expectedImg, 0644); err != nil {
		t.Fatalf("Failed to write fallback file: %v", err)
	}

	assertDownloadedImage(t, newTestDownloader(t, storageDir), ts.URL, expectedImg)
}
