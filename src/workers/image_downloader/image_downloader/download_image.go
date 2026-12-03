package image_downloader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	qresults "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
)

type RateGate interface {
	WaitAllowed(ctx context.Context) error
	ReportRateLimited(ctx context.Context, retryAfter time.Duration) error
	Paused() bool
	CoolingDown() bool
}

type DownloaderConfig struct {
	MaxRetries    int
	ClientTimeout int
	UserAgent     string
	TimeLimit     int
	StorageDir    string
	// Si es true, se lee el storage
	// Si es false, el storage se ignora al resolver imagenes.
	StorageRead bool
	// Si es true, las respuestas definitivas de la API (200 y 404) se guardan en StorageDir.
	StorageWrite bool
	// Gate coordina el rate limit entre nodos. Si es nil, el Downloader se coordina solo.
	Gate              RateGate
	DefaultRetryAfter time.Duration
}

type Downloader struct {
	client            *http.Client
	maxRetries        int
	userAgent         string
	timeLimit         time.Duration
	maxRateLimitWait  time.Duration
	storage           *ImageStorage
	gate              RateGate
	defaultRetryAfter time.Duration
}

func NewDownloader(config DownloaderConfig) (*Downloader, error) {
	storage, err := NewImageStorage(config.StorageDir, config.StorageRead, config.StorageWrite)
	if err != nil {
		return nil, err
	}

	client := &http.Client{Timeout: time.Duration(config.ClientTimeout) * time.Second}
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
		maxRateLimitWait:  time.Duration(config.ClientTimeout) * time.Second,
		storage:           storage,
		gate:              gate,
		defaultRetryAfter: defaultRetryAfter,
	}, nil
}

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
	return min((baseBackoff<<minAttempt)+jitter, d.timeLimit)
}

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

func (d *Downloader) fromStorageIfPaused(targetUrl string, articleID int) ([]byte, error, bool) {
	if !d.gate.Paused() {
		return nil, nil, false
	}
	data, kind := d.storage.Load(targetUrl)
	switch kind {
	case StoredImage:
		slog.Info("RL served from storage during pause", "article_id", articleID)
		return data, nil, true
	case StoredNotFound:
		slog.Info("RL served from storage during pause", "article_id", articleID, "not_found", true)
		return nil, ErrNotFound, true
	}
	return nil, nil, false
}

func (d *Downloader) waitGate(ctx context.Context, deadline time.Time, articleID int) error {
	if d.gate.CoolingDown() {
		slog.Warn("RL cooling down, skipping API request", "article_id", articleID)
		return ErrRateLimited
	}
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	err := d.gate.WaitAllowed(waitCtx)
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
		if !d.gate.Paused() {
			return nil
		}
		slog.Warn("RL max wait exceeded, skipping API request", "article_id", articleID, "max_wait", d.maxRateLimitWait)
		return ErrRateLimited
	}
	return interrupted(ctx)
}

func (d *Downloader) reportRateLimited(ctx context.Context, deadline time.Time, retryAfter time.Duration, articleID int) error {
	reportCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	err := d.gate.ReportRateLimited(reportCtx, retryAfter)
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && errors.Is(reportCtx.Err(), context.DeadlineExceeded) {
		slog.Warn("RL max wait exceeded while reporting rate limit", "article_id", articleID, "max_wait", d.maxRateLimitWait)
		return ErrRateLimited
	}
	return interrupted(ctx)
}

func (d *Downloader) requestBytesFromAPI(ctx context.Context, targetUrl string, articleID int) ([]byte, error) {
	var waited time.Duration
	rateLimitDeadline := time.Now().Add(d.maxRateLimitWait)

	for attempt := 0; attempt < d.maxRetries; attempt++ {
		if data, err, ok := d.fromStorageIfPaused(targetUrl, articleID); ok {
			return data, err
		}
		if err := d.waitGate(ctx, rateLimitDeadline, articleID); err != nil {
			return nil, err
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
			d.storage.SaveImage(targetUrl, body)
			return body, nil
		}
		if ctx.Err() != nil {
			return nil, interrupted(ctx)
		}

		if resp.StatusCode == http.StatusNotFound {
			slog.Info("Resource not found", "status", resp.StatusCode, "article_id", articleID)
			d.storage.SaveNotFound(targetUrl)
			return nil, ErrNotFound
		}

		if resp.StatusCode == http.StatusTooManyRequests {
			slog.Warn("Received 429 Too Many Requests", "article_id", articleID)
			if err := d.reportRateLimited(ctx, rateLimitDeadline, d.retryAfterOf(resp), articleID); err != nil {
				return nil, err
			}
			attempt--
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

		var apiErr error
		if r.ImageURL == "" {
			result.Error = fmt.Errorf(ExternalAPIError, MissingImageURLError).Error()
			results.Add(result)
			continue
		} else {
			var imageBytes []byte
			imageBytes, apiErr = d.requestBytesFromAPI(ctx, r.ImageURL, id)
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

		if fallbackBytes, kind := d.storage.Load(r.ImageURL); kind == StoredImage {
			slog.Info("Image served from storage fallback", "article_id", r.ArticleID)
			result.ImageBytes = fallbackBytes
			result.Error = ""
			results.Add(result)
		} else {
			slog.Error("Failed to download image and no fallback in storage", "article_id", r.ArticleID, "name", r.Name)
			result.Error = apiErr.Error()
			results.Add(result)
		}
	}
	return qresults.Q2Result{ResultArticles: results}, nil
}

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

func (g *localGate) Paused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return time.Now().Before(g.until)
}

func (g *localGate) CoolingDown() bool {
	return g.Paused()
}

func (g *localGate) ReportRateLimited(_ context.Context, retryAfter time.Duration) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if until := time.Now().Add(retryAfter); until.After(g.until) {
		g.until = until
	}
	return nil
}
