package aboveaveragefilter

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	qresult "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	errors "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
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
	BatchSize                       int
	HeartbeatPort                   string
	ShowHeartbeatLogs               bool
	Persistence                     nodeconfig.Persistence
}

type AboveAverageFilterWorker struct {
	dataInputExchange    middleware.Middleware
	averageInputExchange middleware.Middleware
	outputExchange       middleware.ExchangeMiddleware
	batchSize            int
	clientStates         map[uint64]*ClientState
	yearSplitterAmount   int
	lock                 sync.Mutex
	q5AggregatorPrefix   string
	q5AggregatorAmount   int
	heartbeatResponder   *hc.HeartbeatResponder
}

type ClientState struct {
	articlesWordCounts []messages.NewArticleWordCount
	average            float64
	totalReceivedEofs  int
	receivedAverage    bool
	receivedFinalEof   bool
}

func New(config AboveAverageFilterConfig) (*AboveAverageFilterWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch}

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

	heartbeatResponder, err := hc.NewHeartbeatResponder(config.Id, config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		dataInputExchange.Close()
		averageInputExchange.Close()
		outputExchange.Close()
		return nil, err
	}
	return &AboveAverageFilterWorker{
		dataInputExchange:    dataInputExchange,
		averageInputExchange: averageInputExchange,
		outputExchange:       outputExchange,
		batchSize:            config.BatchSize,
		clientStates:         map[uint64]*ClientState{},
		yearSplitterAmount:   config.YearSplitterAmount,
		lock:                 sync.Mutex{},
		q5AggregatorPrefix:   config.Q5AggregatorPrefix,
		q5AggregatorAmount:   config.Q5AggregatorAmount,
		heartbeatResponder:   heartbeatResponder,
	}, nil
}

func (w *AboveAverageFilterWorker) Run() {
	done := make(chan struct{})
	w.handleSignals(done)
	defer close(done)
	var wg sync.WaitGroup

	w.heartbeatResponder.Start()

	utils.SpawnWithWG(&wg, func() {
		w.dataInputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			w.handleDataMessage(msg, ack, nack)
		})
	})
	utils.SpawnWithWG(&wg, func() {
		w.averageInputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			w.handleAverageMessage(msg, ack, nack)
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

func (w *AboveAverageFilterWorker) handleDataMessage(msg middleware.Message, ack, nack func()) {
	switch msg.MsgCode {
	case messages.NewArticleCountCode:
		if err := w.handleWordCount(msg); err != nil {
			slog.Error("While handling New Article Word Count Batch message", "err", err)
			nack()
			return
		}
	case messages.EOFCode:
		if err := w.handleEOF(msg); err != nil {
			slog.Error("While handling EOF message", "err", err)
			nack()
			return
		}
	default:
		slog.Debug("Received unexpected inner message code")
		nack()
		return
	}
	ack()
}

func (w *AboveAverageFilterWorker) handleWordCount(msg middleware.Message) error {
	wordsCount, err := messages.NewArticleWordCountBatchFromBytes([]byte(msg.Body))
	if err != nil {
		slog.Debug("While reading New Article Word Count Batch message")
		return err
	}
	for _, wc := range wordsCount.Items {
		w.saveWordCount(msg.ClientID, *wc)
	}
	return nil
}

func (w *AboveAverageFilterWorker) handleEOF(msg middleware.Message) error {
	canSendResult := false
	utils.WithLock(&w.lock, func() {
		if _, exists := w.clientStates[msg.ClientID]; !exists {
			w.clientStates[msg.ClientID] = &ClientState{}
		}
		state := w.clientStates[msg.ClientID]
		state.totalReceivedEofs++
		if state.totalReceivedEofs >= w.yearSplitterAmount {
			state.receivedFinalEof = true
			if state.receivedAverage {
				canSendResult = true
			}
		}
	})

	if canSendResult {
		if err := w.sendQuery5Result(msg.ClientID); err != nil {
			return err
		}
		if err := w.sendEOF(msg.ClientID); err != nil {
			return err
		}
		utils.WithLock(&w.lock, func() {
			delete(w.clientStates, msg.ClientID)
		})
	}
	return nil
}

func (w *AboveAverageFilterWorker) handleAverageMessage(msg middleware.Message, ack, nack func()) {
	if msg.MsgCode != messages.AverageCode {
		slog.Debug("Received unexpected inner message code")
		nack()
		return
	}
	oldAverage, err := messages.OldAverageFromBytes([]byte(msg.Body))
	if err != nil {
		slog.Error("While reading Old Average message")
		nack()
		return
	}

	canSendResult := false
	utils.WithLock(&w.lock, func() {
		if _, exists := w.clientStates[msg.ClientID]; !exists {
			w.clientStates[msg.ClientID] = &ClientState{}
		}
		state := w.clientStates[msg.ClientID]
		state.average = oldAverage.Average
		state.receivedAverage = true
		if state.receivedFinalEof {
			canSendResult = true
		}
	})

	if canSendResult {
		if err := w.sendQuery5Result(msg.ClientID); err != nil {
			slog.Error("While sending Q5 Result message", "err", err)
			nack()
			return
		}
		if err := w.sendEOF(msg.ClientID); err != nil {
			slog.Error("While sending EOF message", "err", err)
			nack()
			return
		}
		utils.WithLock(&w.lock, func() {
			delete(w.clientStates, msg.ClientID)
		})
	}
	ack()
}

func (w *AboveAverageFilterWorker) saveWordCount(clientID uint64, wordCount messages.NewArticleWordCount) {
	utils.WithLock(&w.lock, func() {
		if _, exists := w.clientStates[clientID]; !exists {
			w.clientStates[clientID] = &ClientState{}
		}
		clientState := w.clientStates[clientID]
		clientState.articlesWordCounts = append(clientState.articlesWordCounts, messages.NewArticleWordCount{
			ArticleID: wordCount.ArticleID,
			URL:       wordCount.URL,
			WordCount: wordCount.WordCount,
		})
	})
}

func (w *AboveAverageFilterWorker) sendQuery5Result(clientID uint64) error {
	var clientState *ClientState
	err := utils.WithLockAndReturn(&w.lock, func() error {
		cs, exists := w.clientStates[clientID]
		if !exists {
			return fmt.Errorf(errors.UnknownClientID)
		}
		clientState = cs
		return nil
	})
	if err != nil {
		return err
	}

	currentBatch := qresult.NewEmptyAboveAverageArticleBatch(w.batchSize)
	for _, wc := range clientState.articlesWordCounts {
		if float64(wc.WordCount) > clientState.average {
			currentBatch.Add(&qresult.AboveAverageArticle{
				ArticleID: wc.ArticleID,
				URL:       wc.URL,
				WordCount: wc.WordCount,
			})

			if currentBatch.Len() >= w.batchSize {
				if err := w.sendBatch(clientID, currentBatch); err != nil {
					return err
				}
				currentBatch = qresult.NewEmptyAboveAverageArticleBatch(w.batchSize)
			}
		}
	}
	if currentBatch.Len() > 0 {
		if err := w.sendBatch(clientID, currentBatch); err != nil {
			return err
		}
	}
	return nil
}

func (w *AboveAverageFilterWorker) sendBatch(clientID uint64, batch generic.Batch[*qresult.AboveAverageArticle]) error {
	resultMessage, err := middleware.NewMessage(clientID, messages.Q5ResultCode, &batch)
	if err != nil {
		return err
	}
	targetNode := utils.GetTargetNodeByClientID(clientID, w.q5AggregatorAmount)
	routingKey := utils.GenerateRoutingKey(w.q5AggregatorPrefix, targetNode)
	return w.outputExchange.SendToKey(*resultMessage, routingKey)
}

func (w *AboveAverageFilterWorker) sendEOF(clientID uint64) error {
	eof := messages.EofMsg{}
	eofMsg, err := middleware.NewMessage(clientID, messages.EOFCode, &eof)
	if err != nil {
		slog.Debug("While creating EOF message", "err", err)
		return err
	}
	targetNode := utils.GetTargetNodeByClientID(clientID, w.q5AggregatorAmount)
	routingKey := utils.GenerateRoutingKey(w.q5AggregatorPrefix, targetNode)
	if err := w.outputExchange.SendToKey(*eofMsg, routingKey); err != nil {
		slog.Debug("While sending EOF message", "err", err)
		return err
	}
	return nil
}
