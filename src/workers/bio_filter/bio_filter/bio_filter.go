package bio_filter

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type Config struct {
	Id                    int
	MomHost               string
	MomPort               int
	BioFilterPrefix       string
	ImageDownloaderAmount int
	ImageDownloaderPrefix string
	YearFilterAmount      int
	HeartbeatPort         string
	ShowHeartbeatLogs     bool
	Persistence           nodeconfig.Persistence
}

type BioFilterWorker struct {
	node                  *pipeline.Node
	inputExchange         middleware.Middleware
	outputExchange        middleware.ExchangeMiddleware
	imageDownloaderAmount int
	imageDownloaderPrefix string
	heartbeatResponder    *hc.HeartbeatResponder
}

func New(config Config) (*BioFilterWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.BioFilterPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.BioFilterPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}
	outputExchange, err := middleware.CreateExchangeMiddleware(config.ImageDownloaderPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, err
	}
	heartbeatResponder, err := hc.NewHeartbeatResponder(getNodeName(config.Id), config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		inputExchange.Close()
		outputExchange.Close()
		return nil, err
	}
	worker := &BioFilterWorker{
		inputExchange:         inputExchange,
		outputExchange:        outputExchange,
		imageDownloaderAmount: config.ImageDownloaderAmount,
		imageDownloaderPrefix: config.ImageDownloaderPrefix,
		heartbeatResponder:    heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.BioFilterStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders:     func(uint64) []uint16 { return utils.NodeKeys(utils.YearFilterStage, config.YearFilterAmount) },
		Accepts:     []messages.InnerMsgCode{messages.BioCandidateCode},
		Process:     worker.process,
		EOFTargets:  worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *BioFilterWorker) Run() {
	done := make(chan struct{})
	w.handleSignals(done)
	defer close(done)
	var wg sync.WaitGroup

	w.heartbeatResponder.Start()
	w.node.Start()

	utils.SpawnWithWG(&wg, func() {
		w.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			w.handleMessage(msg, ack, nack)
		})
	})
	wg.Wait()
	w.shutdown()
}

func (w *BioFilterWorker) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("Graceful shutdown started...")
			w.inputExchange.StopConsuming()
		case <-done:
			return
		}
	}()
}

func (w *BioFilterWorker) shutdown() {
	w.heartbeatResponder.Stop()
	// Antes de cerrar las conexiones: persiste y ackea lo pendiente.
	w.node.Close()
	if err := w.inputExchange.Close(); err != nil {
		slog.Error("While closing input exchange", "err", err)
	}
	if err := w.outputExchange.Close(); err != nil {
		slog.Error("While closing output exchange", "err", err)
	}
}

func (w *BioFilterWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *BioFilterWorker) process(msg middleware.Message) ([]pipeline.Output, error) {
	batch, err := messages.BioCandidateBatchFromBytes([]byte(msg.Body))
	if err != nil {
		return nil, err
	}
	result := filterBioCandidates(*batch)

	// Agrupar ImageCandidate por target node
	imagesByNode := make(map[int]generic.Batch[*messages.ImageCandidate])
	for _, item := range result.Items {
		targetNode := utils.GetTargetNodeByArticleID(item.ArticleID, w.imageDownloaderAmount)
		b, exists := imagesByNode[targetNode]
		if !exists {
			b = messages.NewEmptyImageCandidateBatch(0)
		}
		b.Add(item)
		imagesByNode[targetNode] = b
	}
	var outputs []pipeline.Output
	for node, b := range imagesByNode {
		routingKey := utils.GenerateRoutingKey(w.imageDownloaderPrefix, node)
		out, err := pipeline.NewOutput(w.outputExchange, routingKey, messages.ImageCandidateCode, &b)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}
	return outputs, nil
}

func (w *BioFilterWorker) eofTargets(uint64) []pipeline.Target {
	var targets []pipeline.Target
	for n := 0; n < w.imageDownloaderAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchange, Key: utils.GenerateRoutingKey(w.imageDownloaderPrefix, n)})
	}
	return targets
}

func filterBioCandidates(candidates generic.Batch[*messages.BioCandidate]) generic.Batch[*messages.ImageCandidate] {
	filtered := messages.NewEmptyImageCandidateBatch(candidates.Len())
	for _, candidate := range candidates.Items {
		sectionsLower := strings.ToLower(candidate.Sections)
		if strings.Contains(sectionsLower, "biography") || strings.Contains(sectionsLower, "biographie") {
			filtered.Add(&messages.ImageCandidate{
				ArticleID: candidate.ArticleID,
				ImageURL:  candidate.ImageURL,
				Name:      candidate.Name,
				URL:       candidate.URL,
			})
		}
	}
	return filtered
}

func getNodeName(id int) string {
	return fmt.Sprintf("bio_filter_%d", id)
}
