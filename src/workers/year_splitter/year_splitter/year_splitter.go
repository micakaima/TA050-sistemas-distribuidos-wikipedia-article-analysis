package yearsplitter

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

const SPLITTER_YEAR = 2020

type YearSplitterConfig struct {
	Id                        int
	MomHost                   string
	MomPort                   int
	InputQueue                string
	YearSplitterPrefix        string
	VocabularyExtractorAmount int
	OldArticlesAveragerAmount int
	OldArticlesAveragerPrefix string
	AboveAverageFilterAmount  int
	AboveAverageFilterPrefix  string
	HeartbeatPort             string
	ShowHeartbeatLogs         bool
	Persistence               nodeconfig.Persistence
}

type YearSplitterWorker struct {
	node                      *pipeline.Node
	inputExchange             middleware.Middleware
	outputExchangeOld         middleware.ExchangeMiddleware
	outputExchangeNew         middleware.ExchangeMiddleware
	oldArticlesAveragerAmount int
	oldArticlesAveragerPrefix string
	aboveAverageFilterAmount  int
	aboveAverageFilterPrefix  string
	heartbeatResponder        *hc.HeartbeatResponder
}

func New(config YearSplitterConfig) (*YearSplitterWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.YearSplitterPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.YearSplitterPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}

	outputExchangeOld, err := middleware.CreateExchangeMiddleware(config.OldArticlesAveragerPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, err
	}

	outputExchangeNew, err := middleware.CreateExchangeMiddleware(config.AboveAverageFilterPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		outputExchangeOld.Close()
		return nil, err
	}

	heartbeatResponder, err := hc.NewHeartbeatResponder(getNodeName(config.Id), config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		inputExchange.Close()
		outputExchangeOld.Close()
		outputExchangeNew.Close()
		return nil, err
	}

	worker := &YearSplitterWorker{
		inputExchange:             inputExchange,
		outputExchangeOld:         outputExchangeOld,
		outputExchangeNew:         outputExchangeNew,
		oldArticlesAveragerAmount: config.OldArticlesAveragerAmount,
		oldArticlesAveragerPrefix: config.OldArticlesAveragerPrefix,
		aboveAverageFilterAmount:  config.AboveAverageFilterAmount,
		aboveAverageFilterPrefix:  config.AboveAverageFilterPrefix,
		heartbeatResponder:        heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.YearSplitterStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders: func(uint64) []uint16 {
			return utils.NodeKeys(utils.VocabularyExtractorStage, config.VocabularyExtractorAmount)
		},
		Accepts:    []messages.InnerMsgCode{messages.WordCountCode},
		Process:    worker.process,
		EOFTargets: worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *YearSplitterWorker) Run() {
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

func (w *YearSplitterWorker) handleSignals(done chan struct{}) {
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

func (w *YearSplitterWorker) shutdown() {
	w.heartbeatResponder.Stop()
	// Antes de cerrar las conexiones: persiste y ackea lo pendiente.
	w.node.Close()
	if err := w.inputExchange.Close(); err != nil {
		slog.Error("While closing input queue", "err", err)
	}
	if err := w.outputExchangeOld.Close(); err != nil {
		slog.Error("While closing Old output exchange", "err", err)
	}
	if err := w.outputExchangeNew.Close(); err != nil {
		slog.Error("While closing New output exchange", "err", err)
	}
}

func splitByYear(wordCountBatch generic.Batch[*messages.WordCount]) (generic.Batch[*messages.OldArticleWordCount], generic.Batch[*messages.NewArticleWordCount]) {
	oldArticlesWordCount := messages.NewEmptyOldArticleWordCountBatch(0)
	newArticlesWordCount := messages.NewEmptyNewArticleWordCountBatch(0)

	for _, a := range wordCountBatch.Items {
		year := time.UnixMilli(a.DateModified).UTC().Year()
		if year <= SPLITTER_YEAR {
			oldArticlesWordCount.Add(&messages.OldArticleWordCount{
				ArticleID: a.ArticleID,
				WordCount: a.WordCount,
			})
		} else {
			newArticlesWordCount.Add(&messages.NewArticleWordCount{
				ArticleID: a.ArticleID,
				URL:       a.URL,
				WordCount: a.WordCount,
			})
		}
	}
	return oldArticlesWordCount, newArticlesWordCount
}

func (w *YearSplitterWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *YearSplitterWorker) process(msg middleware.Message) ([]pipeline.Output, error) {
	wordCountBatch, err := messages.WordCountBatchFromBytes([]byte(msg.Body))
	if err != nil {
		return nil, err
	}
	oldArticlesCount, newArticlesCount := splitByYear(*wordCountBatch)

	oldTarget := w.oldAveragerTarget(msg.ClientID)
	oldOutput, err := pipeline.NewOutput(oldTarget.Exchange, oldTarget.Key, messages.OldArticleCountCode, &oldArticlesCount)
	if err != nil {
		return nil, err
	}
	outputs := []pipeline.Output{oldOutput}

	articlesByNode := make(map[int]generic.Batch[*messages.NewArticleWordCount])
	for _, item := range newArticlesCount.Items {
		targetNode := utils.GetTargetNodeByArticleID(item.ArticleID, w.aboveAverageFilterAmount)
		b, exists := articlesByNode[targetNode]
		if !exists {
			b = messages.NewEmptyNewArticleWordCountBatch(0)
		}
		b.Add(item)
		articlesByNode[targetNode] = b
	}
	for node, b := range articlesByNode {
		target := w.aboveAverageTarget(node)
		out, err := pipeline.NewOutput(target.Exchange, target.Key, messages.NewArticleCountCode, &b)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}
	return outputs, nil
}

func (w *YearSplitterWorker) oldAveragerTarget(clientID uint64) pipeline.Target {
	targetNode := utils.GetTargetNodeByClientID(clientID, w.oldArticlesAveragerAmount)
	return pipeline.Target{Exchange: w.outputExchangeOld, Key: utils.GenerateRoutingKey(w.oldArticlesAveragerPrefix, targetNode)}
}

func (w *YearSplitterWorker) aboveAverageTarget(node int) pipeline.Target {
	return pipeline.Target{Exchange: w.outputExchangeNew, Key: utils.GenerateRoutingKey(w.aboveAverageFilterPrefix, node)}
}

func (w *YearSplitterWorker) eofTargets(clientID uint64) []pipeline.Target {
	targets := []pipeline.Target{w.oldAveragerTarget(clientID)}
	for n := 0; n < w.aboveAverageFilterAmount; n++ {
		targets = append(targets, w.aboveAverageTarget(n))
	}
	return targets
}

func getNodeName(id int) string {
	return fmt.Sprintf("year_splitter_%d", id)
}
