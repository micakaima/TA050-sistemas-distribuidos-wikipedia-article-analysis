package partialtopaggregator

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sort"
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

const topWordsAmount = 20

type PartialTopAggregatorConfig struct {
	Id                         int
	MomHost                    string
	MomPort                    int
	PartialTopAggregatorPrefix string
	Q4AggregatorPrefix         string
	Q4AggregatorAmount         int
	VocabularyExtractorAmount  int
	HeartbeatPort              string
	ShowHeartbeatLogs          bool
	Persistence                nodeconfig.Persistence
}

type PartialTopAggregatorWorker struct {
	node               *pipeline.Node
	inputExchange      middleware.Middleware
	outputExchange     middleware.ExchangeMiddleware
	q4AggregatorPrefix string
	q4AggregatorAmount int
	heartbeatResponder *hc.HeartbeatResponder
}

func New(config PartialTopAggregatorConfig) (*PartialTopAggregatorWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.PartialTopAggregatorPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.PartialTopAggregatorPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}

	outputExchange, err := middleware.CreateExchangeMiddleware(config.Q4AggregatorPrefix, []string{}, connSettings)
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

	worker := &PartialTopAggregatorWorker{
		inputExchange:      inputExchange,
		outputExchange:     outputExchange,
		q4AggregatorPrefix: config.Q4AggregatorPrefix,
		q4AggregatorAmount: config.Q4AggregatorAmount,
		heartbeatResponder: heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.PartialTopAggregatorStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders: func(uint64) []uint16 {
			return utils.NodeKeys(utils.VocabularyExtractorStage, config.VocabularyExtractorAmount)
		},
		Accepts:    []messages.InnerMsgCode{messages.PartialTopCandidateCode},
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

func (w *PartialTopAggregatorWorker) Run() {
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

func (w *PartialTopAggregatorWorker) handleSignals(done chan struct{}) {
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

func (w *PartialTopAggregatorWorker) shutdown() {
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

func (w *PartialTopAggregatorWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *PartialTopAggregatorWorker) validate(msg middleware.Message) ([]pipeline.Output, error) {
	_, err := messages.PartialTopCandidateBatchFromBytes(msg.Body)
	return nil, err
}

func (w *PartialTopAggregatorWorker) finish(clientID uint64, data pipeline.Replay) ([]pipeline.Output, error) {
	slog.Info("Building Q4 partial result", "client", clientID)
	topWords, err := buildTopWords(data)
	if err != nil {
		return nil, err
	}
	wordsBatch := qresults.NewEmptyWordFrequencyBatch(len(topWords))
	for _, word := range topWords {
		wordsBatch.Add(word)
	}

	result := qresults.Q4Result{TopWords: wordsBatch}
	target := w.q4Target(clientID)
	out, err := pipeline.NewOutput(target.Exchange, target.Key, messages.TopWordsPartialCode, &result)
	if err != nil {
		return nil, err
	}
	return []pipeline.Output{out}, nil
}

// buildTopWords devuelve las top 20 palabras (count desc, word asc) de la partición del cliente.
func buildTopWords(data pipeline.Replay) ([]*qresults.WordFrequency, error) {
	counts := map[string]uint32{}
	err := data(func(_ messages.InnerMsgCode, body []byte) error {
		candidates, err := messages.PartialTopCandidateBatchFromBytes(body)
		if err != nil {
			return err
		}
		for _, candidate := range candidates.Items {
			counts[candidate.Word]++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	words := make([]*qresults.WordFrequency, 0, len(counts))
	for word, count := range counts {
		words = append(words, &qresults.WordFrequency{Word: word, Count: count})
	}
	sort.Slice(words, func(i, j int) bool {
		if words[i].Count != words[j].Count {
			return words[i].Count > words[j].Count // count desc
		}
		return words[i].Word < words[j].Word // word asc
	})
	if len(words) > topWordsAmount {
		words = words[:topWordsAmount]
	}
	return words, nil
}

func (w *PartialTopAggregatorWorker) q4Target(clientID uint64) pipeline.Target {
	targetNode := utils.GetTargetNodeByClientID(clientID, w.q4AggregatorAmount)
	return pipeline.Target{Exchange: w.outputExchange, Key: utils.GenerateRoutingKey(w.q4AggregatorPrefix, targetNode)}
}

func (w *PartialTopAggregatorWorker) eofTargets(clientID uint64) []pipeline.Target {
	return []pipeline.Target{w.q4Target(clientID)}
}

func getNodeName(id int) string {
	return fmt.Sprintf("partial_top_aggregator_%d", id)
}
