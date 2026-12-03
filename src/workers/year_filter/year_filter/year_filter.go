package year_filter

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type Config struct {
	Id                  int
	MomHost             string
	MomPort             int
	YearFilterPrefix    string
	EnglishFilterAmount int
	EnglishFilterPrefix string
	BioFilterAmount     int
	BioFilterPrefix     string
	Year                int
	ColumnFilterAmount  int
	HeartbeatPort       string
	ShowHeartbeatLogs   bool
	Persistence         nodeconfig.Persistence
}

type YearFilterWorker struct {
	node                  *pipeline.Node
	inputExchange         middleware.Middleware
	outputExchangeEnglish middleware.ExchangeMiddleware
	outputExchangeBio     middleware.ExchangeMiddleware
	year                  int
	englishFilterAmount   int
	englishFilterPrefix   string
	bioFilterAmount       int
	bioFilterPrefix       string
	heartbeatResponder    *hc.HeartbeatResponder
}

func New(config Config) (*YearFilterWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.YearFilterPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.YearFilterPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}

	outputExchangeEnglish, err := middleware.CreateExchangeMiddleware(config.EnglishFilterPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, err
	}

	outputExchangeBio, err := middleware.CreateExchangeMiddleware(config.BioFilterPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		outputExchangeEnglish.Close()
		return nil, err
	}

	heartbeatResponder, err := hc.NewHeartbeatResponder(getNodeName(config.Id), config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		inputExchange.Close()
		outputExchangeEnglish.Close()
		outputExchangeBio.Close()
		return nil, err
	}

	worker := &YearFilterWorker{
		inputExchange:         inputExchange,
		outputExchangeEnglish: outputExchangeEnglish,
		outputExchangeBio:     outputExchangeBio,
		year:                  config.Year,
		englishFilterAmount:   config.EnglishFilterAmount,
		englishFilterPrefix:   config.EnglishFilterPrefix,
		bioFilterAmount:       config.BioFilterAmount,
		bioFilterPrefix:       config.BioFilterPrefix,
		heartbeatResponder:    heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.YearFilterStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders:     func(uint64) []uint16 { return utils.NodeKeys(utils.ColumnFilterStage, config.ColumnFilterAmount) },
		Accepts:     []messages.InnerMsgCode{messages.YearCandidateCode},
		Process:     worker.process,
		EOFTargets:  worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *YearFilterWorker) Run() {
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

func (w *YearFilterWorker) handleSignals(done chan struct{}) {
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

func (w *YearFilterWorker) shutdown() {
	w.heartbeatResponder.Stop()
	// Antes de cerrar las conexiones: persiste y ackea lo pendiente.
	w.node.Close()
	if err := w.inputExchange.Close(); err != nil {
		slog.Error("While closing input exchange", "err", err)
	}
	if err := w.outputExchangeEnglish.Close(); err != nil {
		slog.Error("While closing english output exchange", "err", err)
	}
	if err := w.outputExchangeBio.Close(); err != nil {
		slog.Error("While closing bio output exchange", "err", err)
	}
}

func (w *YearFilterWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *YearFilterWorker) process(msg middleware.Message) ([]pipeline.Output, error) {
	batch, err := messages.YearCandidateBatchFromBytes([]byte(msg.Body))
	if err != nil {
		return nil, err
	}

	englishCandidates, bioCandidates := filterYearCandidates(*batch, w.year)
	var outputs []pipeline.Output

	// Agrupar EnglishCandidate por target node
	englishByNode := make(map[int]generic.Batch[*messages.EnglishCandidate])
	for _, item := range englishCandidates.Items {
		targetNode := utils.GetTargetNodeByArticleID(item.ArticleID, w.englishFilterAmount)
		b, exists := englishByNode[targetNode]
		if !exists {
			b = messages.NewEmptyEnglishCandidateBatch(0)
		}
		b.Add(item)
		englishByNode[targetNode] = b
	}
	for node, b := range englishByNode {
		routingKey := utils.GenerateRoutingKey(w.englishFilterPrefix, node)
		out, err := pipeline.NewOutput(w.outputExchangeEnglish, routingKey, messages.EnglishCandidateCode, &b)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}

	// Agrupar BioCandidate por target node
	bioByNode := make(map[int]generic.Batch[*messages.BioCandidate])
	for _, item := range bioCandidates.Items {
		targetNode := utils.GetTargetNodeByArticleID(item.ArticleID, w.bioFilterAmount)
		b, exists := bioByNode[targetNode]
		if !exists {
			b = messages.NewEmptyBioCandidateBatch(0)
		}
		b.Add(item)
		bioByNode[targetNode] = b
	}
	for node, b := range bioByNode {
		routingKey := utils.GenerateRoutingKey(w.bioFilterPrefix, node)
		out, err := pipeline.NewOutput(w.outputExchangeBio, routingKey, messages.BioCandidateCode, &b)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}

	return outputs, nil
}

func (w *YearFilterWorker) eofTargets(uint64) []pipeline.Target {
	var targets []pipeline.Target
	for n := 0; n < w.englishFilterAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchangeEnglish, Key: utils.GenerateRoutingKey(w.englishFilterPrefix, n)})
	}
	for n := 0; n < w.bioFilterAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchangeBio, Key: utils.GenerateRoutingKey(w.bioFilterPrefix, n)})
	}
	return targets
}

func filterYearCandidates(candidates generic.Batch[*messages.YearCandidate], year int) (generic.Batch[*messages.EnglishCandidate], generic.Batch[*messages.BioCandidate]) {
	englishCandidates := messages.NewEmptyEnglishCandidateBatch(candidates.Len())
	bioCandidates := messages.NewEmptyBioCandidateBatch(candidates.Len())
	limitYear := time.Date(year+1, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

	for _, candidate := range candidates.Items {
		if candidate.DateModified >= limitYear {
			continue
		}
		englishCandidates.Add(&messages.EnglishCandidate{
			ArticleID:    candidate.ArticleID,
			DateModified: candidate.DateModified,
			InLanguage:   candidate.InLanguage,
			URL:          candidate.URL,
		})
		bioCandidates.Add(&messages.BioCandidate{
			ArticleID: candidate.ArticleID,
			ImageURL:  candidate.ImageURL,
			Name:      candidate.Name,
			Sections:  candidate.Sections,
			URL:       candidate.URL,
		})
	}

	return englishCandidates, bioCandidates
}

func getNodeName(id int) string {
	return fmt.Sprintf("year_filter_%d", id)
}
