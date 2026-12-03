package sharedwordsaggregator

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	qresults "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type SharedWordsAggregatorConfig struct {
	Id                          int
	MomHost                     string
	MomPort                     int
	SharedWordsAggregatorPrefix string
	Q3AggregatorPrefix          string
	Q3AggregatorAmount          int
	VocabularyExtractorAmount   int
	ResultBatchSize             int
	HeartbeatPort               string
	ShowHeartbeatLogs           bool
	Persistence                 nodeconfig.Persistence
}

type SharedWordsAggregatorWorker struct {
	node               *pipeline.Node
	inputExchange      middleware.Middleware
	outputExchange     middleware.ExchangeMiddleware
	q3AggregatorPrefix string
	q3AggregatorAmount int
	resultBatchSize    int
	heartbeatResponder *hc.HeartbeatResponder
}

func New(config SharedWordsAggregatorConfig) (*SharedWordsAggregatorWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.SharedWordsAggregatorPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.SharedWordsAggregatorPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}

	outputExchange, err := middleware.CreateExchangeMiddleware(config.Q3AggregatorPrefix, []string{}, connSettings)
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

	worker := &SharedWordsAggregatorWorker{
		inputExchange:      inputExchange,
		outputExchange:     outputExchange,
		q3AggregatorPrefix: config.Q3AggregatorPrefix,
		q3AggregatorAmount: config.Q3AggregatorAmount,
		resultBatchSize:    config.ResultBatchSize,
		heartbeatResponder: heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.SharedWordsAggregatorStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders: func(uint64) []uint16 {
			return utils.NodeKeys(utils.VocabularyExtractorStage, config.VocabularyExtractorAmount)
		},
		Accepts:    []messages.InnerMsgCode{messages.SharedWordCandidateCode},
		Process:    worker.validate,
		Retain:     true,
		Finish:     worker.finish,
		EOFTargets: worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *SharedWordsAggregatorWorker) Run() {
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

func (w *SharedWordsAggregatorWorker) handleSignals(done chan struct{}) {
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

func (w *SharedWordsAggregatorWorker) shutdown() {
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

func (w *SharedWordsAggregatorWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *SharedWordsAggregatorWorker) validate(msg middleware.Message) ([]pipeline.Output, error) {
	_, err := messages.SharedWordCandidateBatchFromBytes(msg.Body)
	return nil, err
}

// finish emite las palabras vistas en inglés y en francés, ordenadas para que los
// mensajes sean idénticos si el cierre se repite tras una caída.
func (w *SharedWordsAggregatorWorker) finish(clientID uint64, data pipeline.Replay) ([]pipeline.Output, error) {
	slog.Info("Building Q3 partial result", "client", clientID)
	words, err := sharedWords(data)
	if err != nil {
		return nil, err
	}

	chunks := slices.Collect(slices.Chunk(words, w.resultBatchSize))
	if len(chunks) == 0 {
		chunks = [][]string{nil}
	}
	var outputs []pipeline.Output
	target := w.q3Target(clientID)
	for _, chunk := range chunks {
		wordsBatch := qresults.NewEmptySharedWordBatch(len(chunk))
		for _, word := range chunk {
			wordsBatch.Add(&qresults.SharedWord{Word: word})
		}
		result := qresults.Q3Result{ResultWords: wordsBatch}
		out, err := pipeline.NewOutput(target.Exchange, target.Key, messages.Q3ResultCode, &result)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}
	return outputs, nil
}

// sharedWords devuelve, ordenadas, las palabras presentes en ambos idiomas (en y fr).
func sharedWords(data pipeline.Replay) ([]string, error) {
	const inEnglish, inFrench = 1, 2
	languages := map[string]uint8{}
	err := data(func(_ messages.InnerMsgCode, body []byte) error {
		candidates, err := messages.SharedWordCandidateBatchFromBytes(body)
		if err != nil {
			return err
		}
		for _, candidate := range candidates.Items {
			switch candidate.InLanguage {
			case "en":
				languages[candidate.Word] |= inEnglish
			case "fr":
				languages[candidate.Word] |= inFrench
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var words []string
	for word, seen := range languages {
		if seen == inEnglish|inFrench {
			words = append(words, word)
		}
	}
	slices.Sort(words)
	return words, nil
}

func (w *SharedWordsAggregatorWorker) q3Target(clientID uint64) pipeline.Target {
	targetNode := utils.GetTargetNodeByClientID(clientID, w.q3AggregatorAmount)
	return pipeline.Target{Exchange: w.outputExchange, Key: utils.GenerateRoutingKey(w.q3AggregatorPrefix, targetNode)}
}

func (w *SharedWordsAggregatorWorker) eofTargets(clientID uint64) []pipeline.Target {
	return []pipeline.Target{w.q3Target(clientID)}
}

func getNodeName(id int) string {
	return fmt.Sprintf("shared_words_aggregator_%d", id)
}
