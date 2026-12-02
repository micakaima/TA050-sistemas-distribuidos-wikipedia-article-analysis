package logic

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	qresults "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
)

const (
	ExternalAPIError       string = "External API error: %s"
	InternalErrorPrefix    string = "Internal error: "
	Error404Error          string = "Status Not Found (Error 404)"
	FailedAllAttemptsError string = "Failed all attempts for download"
	MissingImageURLError   string = "Missing Image URL Error"
)

// ErrInterrupted indica que la descarga se corto porque el nodo se esta apagando. No es un
// fallo de la API: el batch no debe resolverse con el fallback, sino reprocesarse (nack).
var ErrInterrupted = errors.New("download interrupted by shutdown")

// RateGate coordina el rate limit de la API entre todos los downloaders. Solo quien lo
// implementa decide cuanto hay que esperar: el Downloader no arma esperas propias por 429.
type RateGate interface {
	// Bloquea hasta que se pueda consultar la API. Devuelve error solo si ctx se cancela.
	WaitAllowed(ctx context.Context) error
	// Informa un rate limit de la API (con su Retry-After) y bloquea hasta que quien
	// coordina haya fijado la pausa. Despues de volver, WaitAllowed aplica esa pausa.
	ReportRateLimited(ctx context.Context, retryAfter time.Duration) error
}

type DownloaderConfig struct {
	MaxRetries    int
	ClientTimeout int
	UserAgent     string
	TimeLimit     int
	StorageDir    string
	// Gate coordina el rate limit entre nodos. Si es nil, el Downloader se coordina solo.
	Gate RateGate
	// Espera asumida ante un 429 sin Retry-After valido.
	DefaultRetryAfter time.Duration
	// Inyeccion de fallas para pruebas: probabilidad de que una request responda un 429
	// simulado (sin llegar a la API) con ese Retry-After en segundos.
	Simulated429Prob          float64
	Simulated429RetryAfterSec int
}

type Downloader struct {
	client            *http.Client
	maxRetries        int
	userAgent         string
	timeLimit         time.Duration
	storageDir        string
	gate              RateGate
	defaultRetryAfter time.Duration
}

func NewDownloader(config DownloaderConfig) (*Downloader, error) {
	if config.StorageDir == "" {
		return nil, fmt.Errorf("%s Storage directory is required", InternalErrorPrefix)
	}
	if err := os.MkdirAll(config.StorageDir, 0755); err != nil {
		return nil, fmt.Errorf("%s failed to prepare storage dir %s: %w", InternalErrorPrefix, config.StorageDir, err)
	}
	info, err := os.Stat(config.StorageDir)
	if err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%s invalid storage directory %s", InternalErrorPrefix, config.StorageDir)
	}

	client := &http.Client{Timeout: time.Duration(config.ClientTimeout) * time.Second}
	if config.Simulated429Prob > 0 {
		client.Transport = &simulatedRateLimit{
			next:          http.DefaultTransport,
			prob:          config.Simulated429Prob,
			retryAfterSec: max(config.Simulated429RetryAfterSec, 1),
		}
	}
	gate := config.Gate
	if gate == nil {
		gate = &localGate{}
	}
	defaultRetryAfter := config.DefaultRetryAfter
	if defaultRetryAfter <= 0 {
		defaultRetryAfter = 5 * time.Second
	}
	return &Downloader{
		client:            client,
		maxRetries:        config.MaxRetries,
		userAgent:         config.UserAgent,
		timeLimit:         time.Duration(config.TimeLimit) * time.Second,
		storageDir:        config.StorageDir,
		gate:              gate,
		defaultRetryAfter: defaultRetryAfter,
	}, nil
}

// Espera local ante un error que no es de rate limit (red, 5xx). Devuelve false si no quedan
// reintentos o tiempo, o si ctx se cancela durante la espera.
func (d *Downloader) sleepIfCanRetry(ctx context.Context, attempt int, wait time.Duration, waited *time.Duration) bool {
	if attempt >= d.maxRetries-1 {
		return false
	}
	if *waited+wait > d.timeLimit {
		return false
	}
	*waited += wait
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (d *Downloader) calculateBackoff(attempt int, articleID int) time.Duration {
	const (
		maxAttempts = 10
		baseBackoff = time.Second
		maxJitterMs = int(time.Second / time.Millisecond)
	)
	minAttempt := min(attempt, maxAttempts)
	jitter := time.Duration(articleID%maxJitterMs) * time.Millisecond
	return min((baseBackoff<<minAttempt)+jitter, d.timeLimit) // Exponential backoff: 1s, 2s, 4s, 8s, ...
}

// Interpreta el Retry-After de un 429 (segundos o fecha HTTP). Sin header valido, usa el default.
func (d *Downloader) retryAfterOf(resp *http.Response) time.Duration {
	header := strings.TrimSpace(resp.Header.Get("Retry-After"))
	if seconds, err := strconv.Atoi(header); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(header); err == nil {
		if wait := time.Until(when); wait > 0 {
			return wait
		}
	}
	return d.defaultRetryAfter
}

func interrupted(ctx context.Context) error {
	return fmt.Errorf("%w: %w", ErrInterrupted, context.Cause(ctx))
}

// Pide la URL a la API. Antes de cada request (reintentos incluidos) consulta al RateGate.
// Un 429 se reporta al RateGate y se reintenta la misma imagen sin gastar reintentos: la espera
// la dicta el lider, no este nodo. Los demas errores (red, 5xx) siguen con backoff local.
func (d *Downloader) requestBytesFromAPI(ctx context.Context, targetUrl string, articleID int) ([]byte, error) {
	var waited time.Duration

	for attempt := 0; attempt < d.maxRetries; attempt++ {
		if err := d.gate.WaitAllowed(ctx); err != nil {
			return nil, interrupted(ctx)
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetUrl, nil)
		if err != nil {
			slog.Error("Failed to create HTTP request", "err", err)
			return nil, fmt.Errorf(ExternalAPIError, err.Error())
		}
		req.Header.Set("User-Agent", d.userAgent)

		resp, err := d.client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, interrupted(ctx)
			}
			if attempt < d.maxRetries-1 {
				slog.Warn("HTTP request failed, retrying", "attempt", attempt+1, "err", err)
				if !d.sleepIfCanRetry(ctx, attempt, d.calculateBackoff(attempt, articleID), &waited) {
					break
				}
				continue
			}
			break
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK && err == nil {
			return body, nil
		}
		if ctx.Err() != nil {
			return nil, interrupted(ctx)
		}

		if resp.StatusCode == http.StatusNotFound {
			slog.Info("Resource not found", "status", resp.StatusCode, "article_id", articleID)
			return nil, fmt.Errorf(ExternalAPIError, Error404Error)
		}

		if resp.StatusCode == http.StatusTooManyRequests {
			slog.Warn("Received 429 Too Many Requests", "article_id", articleID)
			if err := d.gate.ReportRateLimited(ctx, d.retryAfterOf(resp)); err != nil {
				return nil, interrupted(ctx)
			}
			attempt-- // el rate limit no consume reintentos: se vuelve a pedir lo mismo
			continue
		}

		slog.Warn("HTTP request failed", "status", resp.StatusCode, "attempt", attempt+1, "err", err)
		if !d.sleepIfCanRetry(ctx, attempt, d.calculateBackoff(attempt, articleID), &waited) {
			slog.Error("HTTP request failed after all retries", "status", resp.StatusCode, "err", err)
			break
		}
	}
	return nil, fmt.Errorf(ExternalAPIError, FailedAllAttemptsError)
}

func (d *Downloader) searchBytesFromFallback(articleID int) ([]byte, error) {
	if d.storageDir == "" {
		return nil, fmt.Errorf(ExternalAPIError, "Storage directory not configured")
	}
	filePath := filepath.Join(d.storageDir, fmt.Sprintf("%d.bin", articleID))
	data, err := os.ReadFile(filePath)
	if err != nil || len(data) == 0 {
		return nil, fmt.Errorf(ExternalAPIError, "Failed to read fallback file")
	}
	return data, nil
}

// Descarga las imagenes del batch. Si ctx se cancela devuelve ErrInterrupted: el batch no debe
// resolverse con el fallback (cambiaria el resultado) sino reprocesarse.
func (d *Downloader) DownloadBatch(ctx context.Context, records generic.Batch[*messages.ImageCandidate]) (qresults.Q2Result, error) {
	results := qresults.NewEmptyImageArticleBatch(0)

	for _, r := range records.Items {
		result := &qresults.ImageArticle{
			ArticleID: r.ArticleID,
			Name:      r.Name,
			URL:       r.URL,
		}
		if r.URL == "" {
			slog.Error("Missing URL for article", "article_id", r.ArticleID, "name", r.Name)
			result.Error = InternalErrorPrefix
			results.Add(result)
			continue
		}
		id, err := strconv.Atoi(r.ArticleID)
		if err != nil {
			slog.Error("Invalid ArticleID format", "article_id", r.ArticleID, "name", r.Name, "err", err)
			result.Error = InternalErrorPrefix
			results.Add(result)
			continue
		}

		if r.ImageURL == "" {
			result.Error = fmt.Errorf(ExternalAPIError, MissingImageURLError).Error()
			results.Add(result)
			continue
		} else {
			imageBytes, apiErr := d.requestBytesFromAPI(ctx, r.ImageURL, id)
			if errors.Is(apiErr, ErrInterrupted) {
				return qresults.Q2Result{}, apiErr
			}
			if apiErr == nil {
				result.ImageBytes = imageBytes
				result.Error = ""
				results.Add(result)
				continue
			}
			slog.Warn("Failed to download image from ImageURL", "article_id", r.ArticleID, "name", r.Name, "err", apiErr)
		}

		if fallbackBytes, fbErr := d.searchBytesFromFallback(id); fbErr == nil {
			result.ImageBytes = fallbackBytes
			result.Error = ""
			results.Add(result)
		} else {
			slog.Error("Failed to download image from fallback URL", "article_id", r.ArticleID, "name", r.Name, "err", fbErr)
			result.Error = fmt.Errorf(ExternalAPIError, Error404Error).Error()
			results.Add(result)
		}
	}
	return qresults.Q2Result{ResultArticles: results}, nil
}

// Gate para un Downloader sin coordinacion con otros nodos: el nodo es su propio lider y
// guarda la pausa en memoria.
type localGate struct {
	mu    sync.Mutex
	until time.Time
}

func (g *localGate) WaitAllowed(ctx context.Context) error {
	for {
		g.mu.Lock()
		wait := time.Until(g.until)
		g.mu.Unlock()
		if wait <= 0 {
			return ctx.Err()
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (g *localGate) ReportRateLimited(_ context.Context, retryAfter time.Duration) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if until := time.Now().Add(retryAfter); until.After(g.until) {
		g.until = until
	}
	return nil
}

// Transporte que responde 429 simulados con cierta probabilidad, sin llegar a la API.
// Permite ejercitar el rate limit en pruebas sin depender de que Wikipedia limite de verdad.
type simulatedRateLimit struct {
	next          http.RoundTripper
	prob          float64
	retryAfterSec int
}

func (s *simulatedRateLimit) RoundTrip(req *http.Request) (*http.Response, error) {
	if rand.Float64() >= s.prob {
		return s.next.RoundTrip(req)
	}
	slog.Info("Simulated 429 injected", "url", req.URL.String())
	return &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Status:     "429 Too Many Requests (simulated)",
		Header:     http.Header{"Retry-After": []string{strconv.Itoa(s.retryAfterSec)}},
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}, nil
}
