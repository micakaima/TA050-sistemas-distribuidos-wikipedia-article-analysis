package image_downloader

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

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
		StorageRead:   true,
	})
	if err != nil {
		t.Fatalf("Failed to create downloader: %v", err)
	}
	return downloader
}

func singleBatch(imageURL string) generic.Batch[*messages.ImageCandidate] {
	return generic.Batch[*messages.ImageCandidate]{
		Items: []*messages.ImageCandidate{
			{
				ArticleID: "99999",
				ImageURL:  imageURL,
				Name:      "Test Article",
				URL:       "https://en.wikipedia.org/wiki/Test",
			},
		},
	}
}

func assertDownloadedImage(t *testing.T, downloader *Downloader, imageURL string, expectedImg []byte) {
	t.Helper()
	res, err := downloader.DownloadBatch(context.Background(), singleBatch(imageURL))
	if err != nil {
		t.Fatalf("DownloadBatch: %v", err)
	}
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
	storage, err := NewImageStorage(storageDir, true, true)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	storage.SaveImage(ts.URL, expectedImg)

	assertDownloadedImage(t, newTestDownloader(t, storageDir), ts.URL, expectedImg)
}

// RateGate falso: registra las llamadas y no espera nada por su cuenta.
type fakeGate struct {
	waits      atomic.Int32
	reports    atomic.Int32
	lastRetry  atomic.Int64
	waitResult func(ctx context.Context) error
}

func (g *fakeGate) WaitAllowed(ctx context.Context) error {
	g.waits.Add(1)
	if g.waitResult != nil {
		return g.waitResult(ctx)
	}
	return ctx.Err()
}

func (g *fakeGate) Paused() bool { return false }

func (g *fakeGate) CoolingDown() bool { return false }

func (g *fakeGate) ReportRateLimited(_ context.Context, retryAfter time.Duration) error {
	g.reports.Add(1)
	g.lastRetry.Store(int64(retryAfter))
	return nil
}

func newGatedDownloader(t *testing.T, storageDir string, gate RateGate) *Downloader {
	t.Helper()
	downloader, err := NewDownloader(DownloaderConfig{
		MaxRetries:    1, // con 1 solo intento: los 429 no deben consumirlo
		ClientTimeout: 2,
		UserAgent:     "TestAgent",
		TimeLimit:     2,
		StorageDir:    storageDir,
		Gate:          gate,
	})
	if err != nil {
		t.Fatal(err)
	}
	return downloader
}

func TestDownloadBatch_429IsReportedToGateAndRetried(t *testing.T) {
	expectedImg := []byte("image-after-rate-limit")
	var requests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) <= 2 {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write(expectedImg)
	}))
	defer ts.Close()

	gate := &fakeGate{}
	started := time.Now()
	assertDownloadedImage(t, newGatedDownloader(t, t.TempDir(), gate), ts.URL, expectedImg)

	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("el Downloader no debe esperar por su cuenta el Retry-After (tardo %v)", elapsed)
	}
	if got := gate.reports.Load(); got != 2 {
		t.Fatalf("se esperaban 2 reportes de 429, hubo %d", got)
	}
	if got := time.Duration(gate.lastRetry.Load()); got != 7*time.Second {
		t.Fatalf("Retry-After reportado %v, se esperaba 7s", got)
	}
	// Se consulta al gate antes de CADA request, incluidos los reintentos.
	if waits, reqs := gate.waits.Load(), requests.Load(); waits != reqs {
		t.Fatalf("WaitAllowed se llamo %d veces para %d requests", waits, reqs)
	}
}

func TestDownloadBatch_429WithoutRetryAfterUsesDefault(t *testing.T) {
	var requests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer ts.Close()

	gate := &fakeGate{}
	downloader, err := NewDownloader(DownloaderConfig{
		MaxRetries: 1, ClientTimeout: 2, UserAgent: "TestAgent", TimeLimit: 2,
		StorageDir: t.TempDir(), Gate: gate, DefaultRetryAfter: 9 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	assertDownloadedImage(t, downloader, ts.URL, []byte("ok"))
	if got := time.Duration(gate.lastRetry.Load()); got != 9*time.Second {
		t.Fatalf("se esperaba la espera por defecto de 9s, obtenido %v", got)
	}
}

func TestDownloadBatch_InterruptedDoesNotUseFallback(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("never-requested"))
	}))
	defer ts.Close()

	storageDir := t.TempDir()
	storage, err := NewImageStorage(storageDir, true, true)
	if err != nil {
		t.Fatal(err)
	}
	storage.SaveImage(ts.URL, []byte("fallback"))
	ctx, cancel := context.WithCancel(context.Background())
	gate := &fakeGate{waitResult: func(ctx context.Context) error {
		cancel() // el nodo se apaga mientras espera la pausa
		return ctx.Err()
	}}
	_, err = newGatedDownloader(t, storageDir, gate).DownloadBatch(ctx, singleBatch(ts.URL))
	if !errors.Is(err, ErrInterrupted) {
		t.Fatalf("se esperaba ErrInterrupted (sin fallback), obtenido %v", err)
	}
}

func TestDownloadBatch_429FailsFastAndResumesAfterRetryAfter(t *testing.T) {
	var requests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer ts.Close()

	downloader := newTestDownloader(t, t.TempDir())
	assertRateLimitedWithin(t, downloader, ts.URL, 500*time.Millisecond)
	if got := requests.Load(); got != 1 {
		t.Fatalf("durante el enfriamiento no se debe volver a llamar a la API, hubo %d requests", got)
	}
	time.Sleep(1100 * time.Millisecond)
	assertDownloadedImage(t, downloader, ts.URL, []byte("ok"))
}

func assertRateLimitedWithin(t *testing.T, downloader *Downloader, imageURL string, maxElapsed time.Duration) {
	t.Helper()
	started := time.Now()
	res, err := downloader.DownloadBatch(context.Background(), singleBatch(imageURL))
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("DownloadBatch: %v", err)
	}
	if got := res.ResultArticles.Items[0].Error; got != ErrRateLimited.Error() {
		t.Fatalf("se esperaba el error %q, obtenido %q", ErrRateLimited.Error(), got)
	}
	if elapsed > maxElapsed {
		t.Fatalf("se espero %v, el maximo era %v", elapsed, maxElapsed)
	}
}

func TestDownloadBatch_429WithLongRetryAfterFailsFast(t *testing.T) {
	var requests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Retry-After", "600")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer ts.Close()

	assertRateLimitedWithin(t, newTestDownloader(t, t.TempDir()), ts.URL, 500*time.Millisecond)
	if got := requests.Load(); got != 1 {
		t.Fatalf("durante la pausa no se debe volver a llamar a la API, hubo %d requests", got)
	}
}

type pausedGate struct{}

func (pausedGate) WaitAllowed(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (pausedGate) Paused() bool { return true }

func (pausedGate) CoolingDown() bool { return true }

func (pausedGate) ReportRateLimited(context.Context, time.Duration) error { return nil }

func TestDownloadBatch_CoolingDownFailsFast(t *testing.T) {
	var requests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte("never-requested"))
	}))
	defer ts.Close()

	assertRateLimitedWithin(t, newGatedDownloader(t, t.TempDir(), pausedGate{}), ts.URL, 500*time.Millisecond)
	if got := requests.Load(); got != 0 {
		t.Fatalf("con la pausa activa no se debe llamar a la API, hubo %d requests", got)
	}
}

type unconfirmedGate struct {
	allowedAt time.Time
}

func (g unconfirmedGate) WaitAllowed(ctx context.Context) error {
	select {
	case <-time.After(time.Until(g.allowedAt)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g unconfirmedGate) Paused() bool { return time.Now().Before(g.allowedAt) }

func (unconfirmedGate) CoolingDown() bool { return false }

func (unconfirmedGate) ReportRateLimited(context.Context, time.Duration) error { return nil }

func TestDownloadBatch_WaitsForLeaderConfirmationWithinMaxWait(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer ts.Close()

	gate := unconfirmedGate{allowedAt: time.Now().Add(500 * time.Millisecond)}
	assertDownloadedImage(t, newGatedDownloader(t, t.TempDir(), gate), ts.URL, []byte("ok"))
}
