package aboveaveragefilter

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	qresult "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type AboveAverageFilterConfig struct {
	Id                              int
	MomHost                         string
	MomPort                         int
	Q5AggregatorPrefix              string
	Q5AggregatorAmount              int
	AboveAverageFilterPrefixData    string
	AboveAverageFilterPrefixAverage string
	YearSplitterAmount              int
	OldArticlesAveragerAmount       int
	BatchSize                       int
	HeartbeatPort                   string
	ShowHeartbeatLogs               bool
	Persistence                     nodeconfig.Persistence
}

type AboveAverageFilterWorker struct {
	node                 *pipeline.Node
	dataInputExchange    middleware.Middleware
	averageInputExchange middleware.Middleware
	outputExchange       middleware.ExchangeMiddleware
	batchSize            int
	q5AggregatorPrefix   string
	q5AggregatorAmount   int
	heartbeatResponder   *hc.HeartbeatResponder
}

func New(config AboveAverageFilterConfig) (*AboveAverageFilterWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	dataInputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.AboveAverageFilterPrefixData, config.Id)}
	dataInputExchange, err := middleware.CreateExchangeMiddleware(config.AboveAverageFilterPrefixData, dataInputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}

	averageInputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.AboveAverageFilterPrefixAverage, config.Id)}
	averageInputExchange, err := middleware.CreateExchangeMiddleware(config.AboveAverageFilterPrefixAverage, averageInputExchangeRoutingKey, connSettings)
	if err != nil {
		dataInputExchange.Close()
		return nil, err
	}

	outputExchange, err := middleware.CreateExchangeMiddleware(config.Q5AggregatorPrefix, []string{}, connSettings)
	if err != nil {
		dataInputExchange.Close()
		averageInputExchange.Close()
		return nil, err
	}

	heartbeatResponder, err := hc.NewHeartbeatResponder(getNodeName(config.Id), config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		dataInputExchange.Close()
		averageInputExchange.Close()
		outputExchange.Close()
		return nil, err
	}
	worker := &AboveAverageFilterWorker{
		dataInputExchange:    dataInputExchange,
		averageInputExchange: averageInputExchange,
		outputExchange:       outputExchange,
		batchSize:            config.BatchSize,
		q5AggregatorPrefix:   config.Q5AggregatorPrefix,
		q5AggregatorAmount:   config.Q5AggregatorAmount,
		heartbeatResponder:   heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.AboveAverageFilterStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: dataInputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders:     worker.senders(config),
		Accepts:     []messages.InnerMsgCode{messages.NewArticleCountCode, messages.AverageCode},
		Process:     worker.validate,
		Retain:      true,
		Finish:      worker.finish,
		EOFTargets:  worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *AboveAverageFilterWorker) Run() {
	done := make(chan struct{})
	w.handleSignals(done)
	defer close(done)
	var wg sync.WaitGroup

	w.heartbeatResponder.Start()
	w.node.Start()

	utils.SpawnWithWG(&wg, func() {
		w.dataInputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			w.handleMessage(msg, ack, nack)
		})
	})
	utils.SpawnWithWG(&wg, func() {
		w.averageInputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			w.handleMessage(msg, ack, nack)
		})
	})

	wg.Wait()
	w.shutdown()
}

func (w *AboveAverageFilterWorker) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("Graceful shutdown started...")
			w.dataInputExchange.StopConsuming()
			w.averageInputExchange.StopConsuming()
		case <-done:
			return
		}
	}()
}

func (w *AboveAverageFilterWorker) shutdown() {
	w.heartbeatResponder.Stop()
	// Antes de cerrar las conexiones: persiste y ackea lo pendiente.
	w.node.Close()
	if err := w.dataInputExchange.Close(); err != nil {
		slog.Error("While closing data input exchange", "err", err)
	}
	if err := w.averageInputExchange.Close(); err != nil {
		slog.Error("While closing average input exchange", "err", err)
	}
	if err := w.outputExchange.Close(); err != nil {
		slog.Error("While closing output exchange", "err", err)
	}
}

func (w *AboveAverageFilterWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

// senders: los EOF de cada year_splitter (datos) y el del old_articles_averager que
// atiende al cliente (promedio).
func (w *AboveAverageFilterWorker) senders(config AboveAverageFilterConfig) func(uint64) []uint16 {
	return func(clientID uint64) []uint16 {
		averager := utils.GetTargetNodeByClientID(clientID, config.OldArticlesAveragerAmount)
		senders := utils.NodeKeys(utils.YearSplitterStage, config.YearSplitterAmount)
		return append(senders, utils.NodeKey(utils.OldArticlesAveragerStage, averager))
	}
}

func (w *AboveAverageFilterWorker) validate(msg middleware.Message) ([]pipeline.Output, error) {
	var err error
	if msg.MsgCode == messages.AverageCode {
		_, err = messages.OldAverageFromBytes(msg.Body)
	} else {
		_, err = messages.NewArticleWordCountBatchFromBytes(msg.Body)
	}
	return nil, err
}

func (w *AboveAverageFilterWorker) finish(clientID uint64, data pipeline.Replay) ([]pipeline.Output, error) {
	var average float64
	var articles []*messages.NewArticleWordCount
	err := data(func(code messages.InnerMsgCode, body []byte) error {
		if code == messages.AverageCode {
			oldAverage, err := messages.OldAverageFromBytes(body)
			if err != nil {
				return err
			}
			average = oldAverage.Average
			return nil
		}
		wordCounts, err := messages.NewArticleWordCountBatchFromBytes(body)
		if err != nil {
			return err
		}
		articles = append(articles, wordCounts.Items...)
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Orden fijo: los chunks deben ser idénticos si el cierre se repite tras una caída.
	slices.SortStableFunc(articles, func(a, b *messages.NewArticleWordCount) int {
		return strings.Compare(a.ArticleID, b.ArticleID)
	})
	var above []*qresult.AboveAverageArticle
	for _, wc := range articles {
		if float64(wc.WordCount) > average {
			above = append(above, &qresult.AboveAverageArticle{ArticleID: wc.ArticleID, URL: wc.URL, WordCount: wc.WordCount})
		}
	}

	target := w.q5Target(clientID)
	var outputs []pipeline.Output
	for chunk := range slices.Chunk(above, max(w.batchSize, 1)) {
		batch := generic.NewBatch(chunk)
		out, err := pipeline.NewOutput(target.Exchange, target.Key, messages.Q5ResultCode, &batch)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}
	return outputs, nil
}

func (w *AboveAverageFilterWorker) q5Target(clientID uint64) pipeline.Target {
	targetNode := utils.GetTargetNodeByClientID(clientID, w.q5AggregatorAmount)
	return pipeline.Target{Exchange: w.outputExchange, Key: utils.GenerateRoutingKey(w.q5AggregatorPrefix, targetNode)}
}

func (w *AboveAverageFilterWorker) eofTargets(clientID uint64) []pipeline.Target {
	return []pipeline.Target{w.q5Target(clientID)}
}

func getNodeName(id int) string {
	return fmt.Sprintf("above_average_filter_%d", id)
}
