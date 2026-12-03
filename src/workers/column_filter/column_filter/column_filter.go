package column_filter

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	article "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/raw_article"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/record"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type Config struct {
	Id                        int
	MomHost                   string
	MomPort                   int
	ColumnFilterPrefix        string
	YearFilterAmount          int
	YearFilterPrefix          string
	VocabularyExtractorAmount int
	VocabularyExtractorPrefix string
	HeartbeatPort             string
	ShowHeartbeatLogs         bool
	Persistence               nodeconfig.Persistence
}

type ColumnFilterWorker struct {
	node                      *pipeline.Node
	inputExchange             middleware.Middleware
	outputExchangeQ1ToQ2      middleware.ExchangeMiddleware
	outputExchangeQ3ToQ5      middleware.ExchangeMiddleware
	yearFilterAmount          int
	yearFilterPrefix          string
	vocabularyExtractorAmount int
	vocabularyExtractorPrefix string
	heartbeatResponder        *hc.HeartbeatResponder
}

func New(config Config) (*ColumnFilterWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.ColumnFilterPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.ColumnFilterPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}
	outputExchangeQ1ToQ2, err := middleware.CreateExchangeMiddleware(config.YearFilterPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, err
	}
	outputExchangeQ3ToQ5, err := middleware.CreateExchangeMiddleware(config.VocabularyExtractorPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		outputExchangeQ1ToQ2.Close()
		return nil, err
	}
	heartbeatResponder, err := hc.NewHeartbeatResponder(getNodeName(config.Id), config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		inputExchange.Close()
		outputExchangeQ1ToQ2.Close()
		outputExchangeQ3ToQ5.Close()
		return nil, err
	}
	worker := &ColumnFilterWorker{
		inputExchange:             inputExchange,
		outputExchangeQ1ToQ2:      outputExchangeQ1ToQ2,
		outputExchangeQ3ToQ5:      outputExchangeQ3ToQ5,
		yearFilterAmount:          config.YearFilterAmount,
		yearFilterPrefix:          config.YearFilterPrefix,
		vocabularyExtractorAmount: config.VocabularyExtractorAmount,
		vocabularyExtractorPrefix: config.VocabularyExtractorPrefix,
		heartbeatResponder:        heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.ColumnFilterStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders: func(clientID uint64) []uint16 {
			return []uint16{utils.NodeKey(utils.GatewayStage, int(utils.ExtractGatewayId(clientID)))}
		},
		Accepts:    []messages.InnerMsgCode{messages.ArticlesBatchCode},
		Process:    worker.process,
		EOFTargets: worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *ColumnFilterWorker) Run() {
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

func (w *ColumnFilterWorker) handleSignals(done chan struct{}) {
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

func (w *ColumnFilterWorker) shutdown() {
	w.heartbeatResponder.Stop()
	// Antes de cerrar las conexiones: persiste y ackea lo pendiente.
	w.node.Close()
	if err := w.inputExchange.Close(); err != nil {
		slog.Error("While closing input exchange", "err", err)
	}
	if err := w.outputExchangeQ1ToQ2.Close(); err != nil {
		slog.Error("While closing output exchange Q1ToQ2", "err", err)
	}
	if err := w.outputExchangeQ3ToQ5.Close(); err != nil {
		slog.Error("While closing output exchange Q3ToQ5", "err", err)
	}
}

func filterByQuery(records []record.Record) (generic.Batch[*messages.YearCandidate], generic.Batch[*messages.RawAbstract]) {
	q1Toq2 := messages.NewEmptyYearCandidateBatch(len(records))
	q3Toq5 := messages.NewEmptyRawAbstractBatch(len(records))

	for _, r := range records {
		q1Toq2.Add(&messages.YearCandidate{
			ArticleID:    r.ArticleID,
			DateModified: r.DateModified,
			ImageURL:     r.Image.ContentURL,
			InLanguage:   r.InLanguage.Identifier,
			Name:         r.Name,
			Sections:     r.Sections,
			URL:          r.URL,
		})
		q3Toq5.Add(&messages.RawAbstract{
			ArticleID:    r.ArticleID,
			DateModified: r.DateModified,
			InLanguage:   r.InLanguage.Identifier,
			URL:          r.URL,
			Abstract:     r.Abstract,
		})
	}
	return q1Toq2, q3Toq5
}

func (w *ColumnFilterWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *ColumnFilterWorker) process(msg middleware.Message) ([]pipeline.Output, error) {
	rawArticlesBatch, err := article.RawArticlesBatchFromBytes([]byte(msg.Body))
	if err != nil {
		return nil, err
	}
	records := article.ArticlesBatchToRecords(*rawArticlesBatch)
	recordsQ1ToQ2, recordsQ3ToQ5 := filterByQuery(records)
	var outputs []pipeline.Output

	// Agrupar YearCandidate por target node para Q1-Q2
	q1q2ByNode := make(map[int]generic.Batch[*messages.YearCandidate])
	for _, item := range recordsQ1ToQ2.Items {
		targetNode := utils.GetTargetNodeByArticleID(item.ArticleID, w.yearFilterAmount)
		b, exists := q1q2ByNode[targetNode]
		if !exists {
			b = messages.NewEmptyYearCandidateBatch(0)
		}
		b.Add(item)
		q1q2ByNode[targetNode] = b
	}
	for node, batch := range q1q2ByNode {
		routingKey := utils.GenerateRoutingKey(w.yearFilterPrefix, node)
		out, err := pipeline.NewOutput(w.outputExchangeQ1ToQ2, routingKey, messages.YearCandidateCode, &batch)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}

	// Agrupar RawAbstract por target node para Q3-Q5
	q3q5ByNode := make(map[int]generic.Batch[*messages.RawAbstract])
	for _, item := range recordsQ3ToQ5.Items {
		targetNode := utils.GetTargetNodeByArticleID(item.ArticleID, w.vocabularyExtractorAmount)
		b, exists := q3q5ByNode[targetNode]
		if !exists {
			b = messages.NewEmptyRawAbstractBatch(0)
		}
		b.Add(item)
		q3q5ByNode[targetNode] = b
	}
	for node, batch := range q3q5ByNode {
		routingKey := utils.GenerateRoutingKey(w.vocabularyExtractorPrefix, node)
		out, err := pipeline.NewOutput(w.outputExchangeQ3ToQ5, routingKey, messages.RawAbstractCode, &batch)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}

	return outputs, nil
}

func (w *ColumnFilterWorker) eofTargets(uint64) []pipeline.Target {
	var targets []pipeline.Target
	for n := 0; n < w.yearFilterAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchangeQ1ToQ2, Key: utils.GenerateRoutingKey(w.yearFilterPrefix, n)})
	}
	for n := 0; n < w.vocabularyExtractorAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchangeQ3ToQ5, Key: utils.GenerateRoutingKey(w.vocabularyExtractorPrefix, n)})
	}
	return targets
}

func getNodeName(id int) string {
	return fmt.Sprintf("column_filter_%d", id)
}
