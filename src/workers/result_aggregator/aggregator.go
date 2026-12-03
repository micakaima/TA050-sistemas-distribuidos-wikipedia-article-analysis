// Package aggregator implementa el sumidero genérico de resultados de una query.
package aggregator

import (
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"
	qresults "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	utils "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type Config[T generic.SerializableMessage] struct {
	Id                  int
	MomHost             string
	MomPort             int
	InputExchangePrefix string
	NodeName            string
	QueryCode           qresults.QueryResultCode
	ExpectedMsgCode     messages.InnerMsgCode
	ExpectedEOFs        int // réplicas del productor de la query
	Stage               utils.StageCode
	UpstreamStage       utils.StageCode
	Handler             qresults.QueryResultHandler[T]
	GatewayPrefix       string
	HeartbeatPort       string
	ShowHeartbeatLogs   bool
	Persistence         nodeconfig.Persistence
}

type Aggregator[T generic.SerializableMessage] struct {
	inputExchange      middleware.Middleware
	outputExchange     middleware.ExchangeMiddleware
	queryCode          qresults.QueryResultCode
	handler            qresults.QueryResultHandler[T]
	gatewayPrefix      string
	node               *pipeline.Node
	heartbeatResponder *hc.HeartbeatResponder
}

func New[T generic.SerializableMessage](config Config[T]) (*Aggregator[T], error) {
	settings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputRoutingKey := []string{utils.GenerateRoutingKey(config.InputExchangePrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.InputExchangePrefix, inputRoutingKey, settings)
	if err != nil {
		return nil, err
	}

	outputExchange, err := middleware.CreateExchangeMiddleware(config.GatewayPrefix, []string{}, settings)
	if err != nil {
		inputExchange.Close()
		return nil, err
	}

	heartbeatResponder, err := hc.NewHeartbeatResponder(config.NodeName, config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		inputExchange.Close()
		outputExchange.Close()
		return nil, err
	}

	aggregator := &Aggregator[T]{
		inputExchange:      inputExchange,
		outputExchange:     outputExchange,
		queryCode:          config.QueryCode,
		handler:            config.Handler,
		gatewayPrefix:      config.GatewayPrefix,
		heartbeatResponder: heartbeatResponder,
	}
	expectedEOFs := max(config.ExpectedEOFs, 1)
	aggregator.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(config.Stage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputRoutingKey[0], Settings: settings},
		Persistence: config.Persistence,
		Senders:     func(uint64) []uint16 { return utils.NodeKeys(config.UpstreamStage, expectedEOFs) },
		Accepts:     []messages.InnerMsgCode{config.ExpectedMsgCode},
		Process:     aggregator.validate,
		Retain:      true,
		Finish:      aggregator.finish,
		EOFTargets:  aggregator.eofTargets,
	})
	if err != nil {
		inputExchange.Close()
		outputExchange.Close()
		return nil, err
	}
	return aggregator, nil
}

func (w *Aggregator[T]) Run() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	w.heartbeatResponder.Start()
	w.node.Start()

	var waitGroup sync.WaitGroup
	utils.SpawnWithWG(&waitGroup, func() {
		if err := w.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			w.handleMessage(msg, ack, nack)
		}); err != nil {
			slog.Error("Consumer stopped", "err", err)
		}
	})

	<-signals
	w.inputExchange.StopConsuming()
	waitGroup.Wait()
	w.shutdown()
}

func (w *Aggregator[T]) shutdown() {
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

func (w *Aggregator[T]) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *Aggregator[T]) validate(msg middleware.Message) ([]pipeline.Output, error) {
	_, err := w.handler.DeserializeArticleBatch(msg.Body)
	return nil, err
}

// finish reúne desde disco los resultados parciales del cliente y publica el resultado
// único de la query.
func (w *Aggregator[T]) finish(clientID uint64, data pipeline.Replay) ([]pipeline.Output, error) {
	resultBatch := w.handler.NewEmptyBatch(0)
	err := data(func(_ messages.InnerMsgCode, body []byte) error {
		partial, err := w.handler.DeserializeArticleBatch(body)
		if err != nil {
			return err
		}
		resultBatch.Merge(*partial)
		return nil
	})
	if err != nil {
		return nil, err
	}

	target := w.gatewayTarget(clientID)
	out, err := pipeline.NewOutput(target.Exchange, target.Key, messages.ResultCode, w.handler.BuildQueryResult(resultBatch))
	if err != nil {
		return nil, err
	}
	slog.Info("[AGGREGATOR] Query resolved", "query", w.queryCode, "client", clientID)
	return []pipeline.Output{out}, nil
}

func (w *Aggregator[T]) gatewayTarget(clientID uint64) pipeline.Target {
	targetNode := utils.ExtractGatewayId(clientID)
	return pipeline.Target{Exchange: w.outputExchange, Key: utils.GenerateRoutingKey(w.gatewayPrefix, int(targetNode))}
}

func (w *Aggregator[T]) eofTargets(clientID uint64) []pipeline.Target {
	return []pipeline.Target{w.gatewayTarget(clientID)}
}
