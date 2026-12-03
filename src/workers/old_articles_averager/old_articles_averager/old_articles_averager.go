package oldarticlesaverager

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type OldArticlesAveragerConfig struct {
	Id                        int
	MomHost                   string
	MomPort                   int
	OldArticlesAveragerPrefix string
	AboveAverageFilterAmount  int
	AboveAverageFilterPrefix  string
	YearSplitterAmount        int
	HeartbeatPort             string
	ShowHeartbeatLogs         bool
	Persistence               nodeconfig.Persistence
}

type OldArticlesAveragerWorker struct {
	node                     *pipeline.Node
	inputExchange            middleware.Middleware
	outputExchange           middleware.ExchangeMiddleware
	aboveAverageFilterAmount int
	aboveAverageFilterPrefix string
	heartbeatResponder       *hc.HeartbeatResponder
}

func New(config OldArticlesAveragerConfig) (*OldArticlesAveragerWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.OldArticlesAveragerPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.OldArticlesAveragerPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}

	outputExchange, err := middleware.CreateExchangeMiddleware(config.AboveAverageFilterPrefix, []string{}, connSettings)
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

	worker := &OldArticlesAveragerWorker{
		inputExchange:            inputExchange,
		outputExchange:           outputExchange,
		aboveAverageFilterAmount: config.AboveAverageFilterAmount,
		aboveAverageFilterPrefix: config.AboveAverageFilterPrefix,
		heartbeatResponder:       heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.OldArticlesAveragerStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders:     func(uint64) []uint16 { return utils.NodeKeys(utils.YearSplitterStage, config.YearSplitterAmount) },
		Accepts:     []messages.InnerMsgCode{messages.OldArticleCountCode},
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

func (w *OldArticlesAveragerWorker) Run() {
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

func (w *OldArticlesAveragerWorker) handleSignals(done chan struct{}) {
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

func (w *OldArticlesAveragerWorker) shutdown() {
	w.heartbeatResponder.Stop()
	// Antes de cerrar las conexiones: persiste y ackea lo pendiente.
	w.node.Close()
	if err := w.inputExchange.Close(); err != nil {
		slog.Error("While closing input queue", "err", err)
	}
	if err := w.outputExchange.Close(); err != nil {
		slog.Error("While closing output queue", "err", err)
	}
}

func (w *OldArticlesAveragerWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *OldArticlesAveragerWorker) validate(msg middleware.Message) ([]pipeline.Output, error) {
	_, err := messages.OldArticleWordCountBatchFromBytes(msg.Body)
	return nil, err
}

// finish envía el promedio del cliente a todas las réplicas de above_average_filter.
func (w *OldArticlesAveragerWorker) finish(clientID uint64, data pipeline.Replay) ([]pipeline.Output, error) {
	average, err := calculateAverage(data)
	if err != nil {
		return nil, err
	}
	slog.Info("Sending old articles average", "client", clientID, "average", average)

	var outputs []pipeline.Output
	for _, target := range w.eofTargets(clientID) {
		out, err := pipeline.NewOutput(target.Exchange, target.Key, messages.AverageCode, &messages.OldAverage{Average: average})
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}
	return outputs, nil
}

func calculateAverage(data pipeline.Replay) (float64, error) {
	var totalWords, totalCount uint64
	err := data(func(_ messages.InnerMsgCode, body []byte) error {
		wordCounts, err := messages.OldArticleWordCountBatchFromBytes(body)
		if err != nil {
			return err
		}
		for _, wc := range wordCounts.Items {
			totalWords += uint64(wc.WordCount)
			totalCount++
		}
		return nil
	})
	if err != nil || totalCount == 0 {
		return 0, err
	}
	return float64(totalWords) / float64(totalCount), nil
}

func (w *OldArticlesAveragerWorker) eofTargets(uint64) []pipeline.Target {
	var targets []pipeline.Target
	for n := 0; n < w.aboveAverageFilterAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchange, Key: utils.GenerateRoutingKey(w.aboveAverageFilterPrefix, n)})
	}
	return targets
}

func getNodeName(id int) string {
	return fmt.Sprintf("old_articles_averager_%d", id)
}
