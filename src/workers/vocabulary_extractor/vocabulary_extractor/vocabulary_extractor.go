package vocabularyextractor

import (
	"fmt"
	"log/slog"
	"maps"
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
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"

	"github.com/bbalet/stopwords"
)

const PUNCTUATION_SYMBOLS = "-.,():;!?[]{}'\""

type VocabularyExtractorConfig struct {
	Id                          int
	MomHost                     string
	MomPort                     int
	VocabularyExtractorPrefix   string
	SharedWordsAggregatorAmount int
	SharedWordsAggregatorPrefix string
	PartialTopAggregatorAmount  int
	PartialTopAggregatorPrefix  string
	YearSplitterAmount          int
	YearSplitterPrefix          string
	ColumnFilterAmount          int
	HeartbeatPort               string
	ShowHeartbeatLogs           bool
	Persistence                 nodeconfig.Persistence
}

type VocabularyExtractorWorker struct {
	node                        *pipeline.Node
	inputExchange               middleware.Middleware
	outputExchangeQ3            middleware.ExchangeMiddleware
	outputExchangeQ4            middleware.ExchangeMiddleware
	outputExchangeQ5            middleware.ExchangeMiddleware
	sharedWordsAggregatorAmount int
	sharedWordsAggregatorPrefix string
	partialTopAggregatorAmount  int
	partialTopAggregatorPrefix  string
	yearSplitterAmount          int
	yearSplitterPrefix          string
	heartbeatResponder          *hc.HeartbeatResponder
}

func New(config VocabularyExtractorConfig) (*VocabularyExtractorWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.VocabularyExtractorPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.VocabularyExtractorPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}

	outputExchangeQ3, err := middleware.CreateExchangeMiddleware(config.SharedWordsAggregatorPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, err
	}
	outputExchangeQ4, err := middleware.CreateExchangeMiddleware(config.PartialTopAggregatorPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		outputExchangeQ3.Close()
		return nil, err
	}
	outputExchangeQ5, err := middleware.CreateExchangeMiddleware(config.YearSplitterPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		outputExchangeQ3.Close()
		outputExchangeQ4.Close()
		return nil, err
	}

	heartbeatResponder, err := hc.NewHeartbeatResponder(getNodeName(config.Id), config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		inputExchange.Close()
		outputExchangeQ3.Close()
		outputExchangeQ4.Close()
		outputExchangeQ5.Close()
		return nil, err
	}
	worker := &VocabularyExtractorWorker{
		inputExchange:               inputExchange,
		outputExchangeQ3:            outputExchangeQ3,
		outputExchangeQ4:            outputExchangeQ4,
		outputExchangeQ5:            outputExchangeQ5,
		sharedWordsAggregatorAmount: config.SharedWordsAggregatorAmount,
		sharedWordsAggregatorPrefix: config.SharedWordsAggregatorPrefix,
		partialTopAggregatorAmount:  config.PartialTopAggregatorAmount,
		partialTopAggregatorPrefix:  config.PartialTopAggregatorPrefix,
		yearSplitterAmount:          config.YearSplitterAmount,
		yearSplitterPrefix:          config.YearSplitterPrefix,
		heartbeatResponder:          heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.VocabularyExtractorStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders:     func(uint64) []uint16 { return utils.NodeKeys(utils.ColumnFilterStage, config.ColumnFilterAmount) },
		Accepts:     []messages.InnerMsgCode{messages.RawAbstractCode},
		Process:     worker.process,
		EOFTargets:  worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *VocabularyExtractorWorker) Run() {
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

func (w *VocabularyExtractorWorker) handleSignals(done chan struct{}) {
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

func (w *VocabularyExtractorWorker) shutdown() {
	w.heartbeatResponder.Stop()
	// Antes de cerrar las conexiones: persiste y ackea lo pendiente.
	w.node.Close()
	if err := w.inputExchange.Close(); err != nil {
		slog.Error("While closing input exchange", "err", err)
	}
	if err := w.outputExchangeQ3.Close(); err != nil {
		slog.Error("While closing Q3 output exchange", "err", err)
	}
	if err := w.outputExchangeQ4.Close(); err != nil {
		slog.Error("While closing Q4 output exchange", "err", err)
	}
	if err := w.outputExchangeQ5.Close(); err != nil {
		slog.Error("While closing Q5 output exchange", "err", err)
	}

}

// groupSharedWordCandidates agrupa los candidatos de Q3 por shard según el hash de la palabra.
func groupSharedWordCandidates(cleanVocabularies generic.Batch[*messages.ExtractedVocabulary], amount int) map[int]*generic.Batch[*messages.SharedWordCandidate] {
	candidatesByNode := make(map[int]*generic.Batch[*messages.SharedWordCandidate])
	for _, v := range cleanVocabularies.Items {
		for _, word := range slices.Sorted(maps.Keys(v.Vocabulary)) {
			targetNode := utils.GetTargetNodeByWord(word, amount)
			if _, exists := candidatesByNode[targetNode]; !exists {
				batch := messages.NewEmptySharedWordCandidateBatch(0)
				candidatesByNode[targetNode] = &batch
			}
			candidatesByNode[targetNode].Add(&messages.SharedWordCandidate{
				ArticleID:  v.ArticleID,
				InLanguage: v.InLanguage,
				Word:       word,
			})
		}
	}
	return candidatesByNode
}

// groupPartialTopCandidates agrupa los candidatos de Q4 por shard según el hash de la palabra.
func groupPartialTopCandidates(cleanVocabularies generic.Batch[*messages.ExtractedVocabulary], amount int) map[int]*generic.Batch[*messages.PartialTopCandidate] {
	candidatesByNode := make(map[int]*generic.Batch[*messages.PartialTopCandidate])
	for _, v := range cleanVocabularies.Items {
		for _, word := range slices.Sorted(maps.Keys(v.Vocabulary)) {
			targetNode := utils.GetTargetNodeByWord(word, amount)
			if _, exists := candidatesByNode[targetNode]; !exists {
				batch := messages.NewEmptyPartialTopCandidateBatch(0)
				candidatesByNode[targetNode] = &batch
			}
			candidatesByNode[targetNode].Add(&messages.PartialTopCandidate{
				ArticleID: v.ArticleID,
				Word:      word,
			})
		}
	}
	return candidatesByNode
}

// groupWordCounts agrupa los WordCount de Q5 por shard según el hash del ArticleID.
func groupWordCounts(cleanVocabularies generic.Batch[*messages.ExtractedVocabulary], amount int) map[int]*generic.Batch[*messages.WordCount] {
	wordCountsByNode := make(map[int]*generic.Batch[*messages.WordCount])
	for _, v := range cleanVocabularies.Items {
		targetNode := utils.GetTargetNodeByArticleID(v.ArticleID, amount)
		if _, exists := wordCountsByNode[targetNode]; !exists {
			batch := messages.NewEmptyWordCountBatch(0)
			wordCountsByNode[targetNode] = &batch
		}
		wordCountsByNode[targetNode].Add(&messages.WordCount{
			ArticleID:    v.ArticleID,
			DateModified: v.DateModified,
			URL:          v.URL,
			WordCount:    v.WordCount,
		})
	}
	return wordCountsByNode
}

func extractCleanVocabularies(rawAbstractBatch generic.Batch[*messages.RawAbstract]) generic.Batch[*messages.ExtractedVocabulary] {
	vocabularies := messages.NewEmptyExtractedVocabularyBatch(rawAbstractBatch.Len())
	for _, abs := range rawAbstractBatch.Items {
		absVocabulary := extractCleanVocabulary(abs.Abstract, abs.InLanguage)
		cleanWordCount := len(absVocabulary)
		vocabularies.Add(&messages.ExtractedVocabulary{
			ArticleID:    abs.ArticleID,
			DateModified: abs.DateModified,
			InLanguage:   abs.InLanguage,
			URL:          abs.URL,
			Vocabulary:   absVocabulary,
			WordCount:    uint32(cleanWordCount),
		})
	}
	return vocabularies
}

func extractCleanVocabulary(abstract string, lang string) map[string]struct{} {
	cleanVocabulary := make(map[string]struct{})
	for _, word := range strings.Fields(abstract) {
		lowercaseWord := strings.ToLower(word)
		cleanWord := strings.Trim(stopwords.CleanString(lowercaseWord, lang, false), PUNCTUATION_SYMBOLS)
		if _, exists := cleanVocabulary[cleanWord]; !exists && len(cleanWord) > 0 && cleanWord != " " {
			cleanVocabulary[cleanWord] = struct{}{}
		}
	}
	return cleanVocabulary
}

func (w *VocabularyExtractorWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *VocabularyExtractorWorker) process(msg middleware.Message) ([]pipeline.Output, error) {
	rawAbstractBatch, err := messages.RawAbstractBatchFromBytes([]byte(msg.Body))
	if err != nil {
		return nil, err
	}
	cleanVocabularies := extractCleanVocabularies(*rawAbstractBatch)
	var outputs []pipeline.Output

	for node, candidates := range groupSharedWordCandidates(cleanVocabularies, w.sharedWordsAggregatorAmount) {
		routingKey := utils.GenerateRoutingKey(w.sharedWordsAggregatorPrefix, node)
		out, err := pipeline.NewOutput(w.outputExchangeQ3, routingKey, messages.SharedWordCandidateCode, candidates)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}
	for node, candidates := range groupPartialTopCandidates(cleanVocabularies, w.partialTopAggregatorAmount) {
		routingKey := utils.GenerateRoutingKey(w.partialTopAggregatorPrefix, node)
		out, err := pipeline.NewOutput(w.outputExchangeQ4, routingKey, messages.PartialTopCandidateCode, candidates)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}
	for node, wordCounts := range groupWordCounts(cleanVocabularies, w.yearSplitterAmount) {
		routingKey := utils.GenerateRoutingKey(w.yearSplitterPrefix, node)
		out, err := pipeline.NewOutput(w.outputExchangeQ5, routingKey, messages.WordCountCode, wordCounts)
		if err != nil {
			return nil, err
		}
		outputs = append(outputs, out)
	}
	return outputs, nil
}

// El EOF se envía a todos los shards de Q3, Q4 y Q5.
func (w *VocabularyExtractorWorker) eofTargets(uint64) []pipeline.Target {
	var targets []pipeline.Target
	for n := 0; n < w.sharedWordsAggregatorAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchangeQ3, Key: utils.GenerateRoutingKey(w.sharedWordsAggregatorPrefix, n)})
	}
	for n := 0; n < w.partialTopAggregatorAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchangeQ4, Key: utils.GenerateRoutingKey(w.partialTopAggregatorPrefix, n)})
	}
	for n := 0; n < w.yearSplitterAmount; n++ {
		targets = append(targets, pipeline.Target{Exchange: w.outputExchangeQ5, Key: utils.GenerateRoutingKey(w.yearSplitterPrefix, n)})
	}
	return targets
}

func getNodeName(id int) string {
	return fmt.Sprintf("vocabulary_extractor_%d", id)
}
