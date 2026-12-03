package english_filter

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
	qresults "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type Config struct {
	Id                  int
	MomHost             string
	MomPort             int
	EnglishFilterPrefix string
	Q1AggregatorPrefix  string
	Q1AggregatorAmount  int
	YearFilterAmount    int
	HeartbeatPort       string
	ShowHeartbeatLogs   bool
	Persistence         nodeconfig.Persistence
}

type EnglishFilterWorker struct {
	node               *pipeline.Node
	inputExchange      middleware.Middleware
	outputExchange     middleware.ExchangeMiddleware
	q1AggregatorAmount int
	q1AggregatorPrefix string
	heartbeatResponder *hc.HeartbeatResponder
}

func New(config Config) (*EnglishFilterWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.EnglishFilterPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.EnglishFilterPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}
	outputExchange, err := middleware.CreateExchangeMiddleware(config.Q1AggregatorPrefix, []string{}, connSettings)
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
	worker := &EnglishFilterWorker{
		inputExchange:      inputExchange,
		outputExchange:     outputExchange,
		q1AggregatorAmount: config.Q1AggregatorAmount,
		q1AggregatorPrefix: config.Q1AggregatorPrefix,
		heartbeatResponder: heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.EnglishFilterStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders:     func(uint64) []uint16 { return utils.NodeKeys(utils.YearFilterStage, config.YearFilterAmount) },
		Accepts:     []messages.InnerMsgCode{messages.EnglishCandidateCode},
		Process:     worker.process,
		EOFTargets:  worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *EnglishFilterWorker) Run() {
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

func (w *EnglishFilterWorker) handleSignals(done chan struct{}) {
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

func (w *EnglishFilterWorker) shutdown() {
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

func (w *EnglishFilterWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *EnglishFilterWorker) process(msg middleware.Message) ([]pipeline.Output, error) {
	batch, err := messages.EnglishCandidateBatchFromBytes([]byte(msg.Body))
	if err != nil {
		return nil, err
	}
	result := filterEnglishCandidates(*batch)
	target := w.q1Target(msg.ClientID)
	out, err := pipeline.NewOutput(target.Exchange, target.Key, messages.Q1ResultCode, &result)
	if err != nil {
		return nil, err
	}
	return []pipeline.Output{out}, nil
}

func (w *EnglishFilterWorker) q1Target(clientID uint64) pipeline.Target {
	targetNode := utils.GetTargetNodeByClientID(clientID, w.q1AggregatorAmount)
	return pipeline.Target{Exchange: w.outputExchange, Key: utils.GenerateRoutingKey(w.q1AggregatorPrefix, targetNode)}
}

func (w *EnglishFilterWorker) eofTargets(clientID uint64) []pipeline.Target {
	return []pipeline.Target{w.q1Target(clientID)}
}

func filterEnglishCandidates(candidates generic.Batch[*messages.EnglishCandidate]) qresults.Q1Result {
	results := qresults.NewEmptyEnglish2020ArticleBatch(0)
	for _, candidate := range candidates.Items {
		if candidate.InLanguage == "en" {
			results.Add(&qresults.English2020Article{ArticleID: candidate.ArticleID, DateModified: candidate.DateModified, URL: candidate.URL})
		}
	}
	return qresults.Q1Result{ResultArticles: results}
}

func getNodeName(id int) string {
	return fmt.Sprintf("english_filter_%d", id)
}
