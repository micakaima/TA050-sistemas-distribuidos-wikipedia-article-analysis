package gateway

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	clientregistry "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/gateway/client_registry"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	qresult "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	article "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/raw_article"
	utils "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type GatewayConfig struct {
	Id                 int
	ServerHost         string
	ServerPort         string
	ColumnFilterAmount int
	ColumnFilterPrefix string
	MomHost            string
	MomPort            int
	GatewayPrefix      string
	ExpectedQueries    int
	HeartbeatPort      string
	ShowHeartbeatLogs  bool
	Persistence        nodeconfig.Persistence
}

type Gateway struct {
	id                   int
	registry             clientregistry.ClientRegistry
	columnFilterExchange middleware.ExchangeMiddleware
	columnFilterAmount   int
	columnFilterPrefix   string
	outputExchange       middleware.ExchangeMiddleware
	listener             net.Listener
	expectedQueries      int
	wg                   sync.WaitGroup
	running              atomic.Bool
	heartbeatResponder   *hc.HeartbeatResponder
}

func NewGateway(config GatewayConfig) (*Gateway, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	columnFilterExchange, err := middleware.CreateExchangeMiddleware(config.ColumnFilterPrefix, []string{}, connSettings)
	if err != nil {
		return nil, err
	}

	outputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.GatewayPrefix, config.Id)}
	outputExchange, err := middleware.CreateExchangeMiddleware(config.GatewayPrefix, outputExchangeRoutingKey, connSettings)
	if err != nil {
		columnFilterExchange.Close()
		return nil, err
	}

	listener, err := net.Listen("tcp", config.ServerHost+":"+config.ServerPort)
	if err != nil {
		columnFilterExchange.Close()
		outputExchange.Close()
		return nil, err
	}

	heartbeatResponder, err := hc.NewHeartbeatResponder(config.Id, config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		columnFilterExchange.Close()
		outputExchange.Close()
		listener.Close()
		return nil, err
	}
	gateway := &Gateway{
		id:                   config.Id,
		registry:             clientregistry.NewClientRegistry(),
		columnFilterExchange: columnFilterExchange,
		columnFilterAmount:   config.ColumnFilterAmount,
		columnFilterPrefix:   config.ColumnFilterPrefix,
		outputExchange:       outputExchange,
		listener:             listener,
		expectedQueries:      config.ExpectedQueries,
		heartbeatResponder:   heartbeatResponder,
	}
	gateway.running.Store(true)
	return gateway, nil
}

func (gateway *Gateway) Run() error {
	defer gateway.listener.Close()
	done := make(chan struct{})
	gateway.handleSignals(done)
	defer close(done)

	gateway.heartbeatResponder.Start()

	utils.SpawnWithWG(&gateway.wg, func() {
		gateway.outputExchange.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
			gateway.handleClientResponse(msg, ack, nack)
		})
	})

	for {
		conn, err := gateway.listener.Accept()
		if err != nil {
			if !gateway.running.Load() {
				break
			}
			gateway.handleShutdown()
			return err
		}
		slog.Info("Client connected...")

		client := clientregistry.NewClientState(conn, uint16(gateway.id))
		gateway.registry.Add(client)

		utils.SpawnWithWG(&gateway.wg, func() {
			gateway.handleClientRequest(client)
		})
	}

	gateway.handleShutdown()
	return nil
}

func (gateway *Gateway) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("SIGTERM signal received")
			gateway.running.Store(false)
			gateway.heartbeatResponder.Stop()
			gateway.listener.Close()
		case <-done:
			return
		}
	}()
}

func (gateway *Gateway) handleShutdown() {
	gateway.outputExchange.StopConsuming()
	gateway.registry.WithLock(func(clients map[uint64]clientregistry.ClientState) {
		for _, clientState := range clients {
			if err := clientState.Conn.Close(); err != nil {
				slog.Debug("While closing client conn")
			}
		}
	})
	gateway.heartbeatResponder.Stop()
	gateway.wg.Wait()
	if err := gateway.columnFilterExchange.Close(); err != nil {
		slog.Debug("While closing column filter exchange")
	}
	if err := gateway.outputExchange.Close(); err != nil {
		slog.Debug("While closing output exchange")
	}
}

// ingestState numera los mensajes que el gateway envía por un cliente. Vive en memoria:
// el gateway no se cae (supuesto de la cátedra).
type ingestState struct {
	batchSeq  uint64
	sentPerCF []uint64 // mensajes de datos enviados a cada column_filter
}

func (gateway *Gateway) nodeKey() uint16 {
	return utils.NodeKey(utils.GatewayStage, gateway.id)
}

func (gateway *Gateway) handleClientRequest(client clientregistry.ClientState) {
	ingest := &ingestState{sentPerCF: make([]uint64, gateway.columnFilterAmount)}
loop:
	for {
		msgType, err := external.ReadMsgCode(client.Conn)
		if err != nil {
			if errors.Is(err, io.EOF) {
				slog.Debug("Client disconnected gracefully")
				return
			}
			slog.Error("While reading message type", "err", err)
			return
		}

		switch msgType {
		case external.ArticlesBatch:
			if err := gateway.handleArticlesBatch(client, ingest); err != nil {
				slog.Error("While handling Articles Batch", "err", err)
				return
			}
		case external.EOF:
			if err := gateway.handleEOF(client, ingest); err != nil {
				slog.Error("While handling EOF message", "err", err)
				return
			}
			break loop
		default:
			slog.Error("Read unexpected message type")
			return
		}
	}
}

func (gateway *Gateway) handleArticlesBatch(client clientregistry.ClientState, ingest *ingestState) error {
	rawArticlesBatch, err := external.ReadArticlesBatch(client.Conn)
	if err != nil {
		slog.Debug("While reading Articles Batch", "err", err)
		return err
	}

	batchesByNode := make(map[int]article.RawArticlesBatch)
	for _, rawArt := range rawArticlesBatch.Items {
		rec := article.RawArticleToRecord(*rawArt)
		targetNode := utils.GetTargetNodeByArticleID(rec.ArticleID, gateway.columnFilterAmount)
		b, exists := batchesByNode[targetNode]
		if !exists {
			b = article.NewEmptyArticlesBatch(0)
		}
		b.Add(rawArt)
		batchesByNode[targetNode] = b
	}

	for node, batch := range batchesByNode {
		batchMessage, err := middleware.NewMessage(client.ClientID, messages.ArticlesBatchCode, &batch)
		if err != nil {
			slog.Debug("While creating Raw Articles Batch message", "err", err)
			return err
		}
		batchMessage.Sender = gateway.nodeKey()
		batchMessage.MsgID = utils.DeriveMsgID(uint64(batchMessage.Sender), client.ClientID, ingest.batchSeq, uint64(node))
		routingKey := utils.GenerateRoutingKey(gateway.columnFilterPrefix, node)
		if err := gateway.columnFilterExchange.SendToKey(*batchMessage, routingKey); err != nil {
			slog.Debug("While sending Raw Articles Batch message", "err", err)
			return err
		}
		ingest.sentPerCF[node]++
	}
	ingest.batchSeq++

	if err := external.WriteAck(client.Conn); err != nil {
		slog.Debug("While writing Ack message", "err", err)
		return err
	}
	return nil
}

func (gateway *Gateway) handleEOF(client clientregistry.ClientState, ingest *ingestState) error {
	slog.Info("Received END_OF_RECORDS message")

	for n := 0; n < gateway.columnFilterAmount; n++ {
		eof := messages.EofMsg{DataCount: ingest.sentPerCF[n]}
		eofMessage, err := middleware.NewMessage(client.ClientID, messages.EOFCode, &eof)
		if err != nil {
			slog.Debug("While creating EOF message", "err", err)
			return err
		}
		eofMessage.Sender = gateway.nodeKey()
		routingKey := utils.GenerateRoutingKey(gateway.columnFilterPrefix, n)
		if err := gateway.columnFilterExchange.SendToKey(*eofMessage, routingKey); err != nil {
			slog.Debug("While sending EOF message", "err", err)
			return err
		}
	}

	if err := external.WriteAck(client.Conn); err != nil {
		slog.Debug("While writing Ack message", "err", err)
		return err
	}
	return nil
}

func (gateway *Gateway) handleClientResponse(msg middleware.Message, ack func(), nack func()) {
	// El cierre del cliente depende de las queries distintas entregadas, no de contar EOFs.
	// Los EOF de los aggregators pueden llegar con el cliente ya cerrado.
	if msg.MsgCode == messages.EOFCode {
		ack()
		return
	}

	clientState, ok := gateway.registry.Get(msg.ClientID)
	if !ok {
		slog.Warn("No client is target for this message", "clientID", msg.ClientID, "msgCode", msg.MsgCode)
		ack()
		return
	}

	switch msg.MsgCode {
	case messages.ResultCode:
		gateway.handleQueryResult(msg, clientState, ack, nack)
	default:
		slog.Debug("Received unexpected inner message code")
		nack()
	}
}

func (gateway *Gateway) handleQueryResult(msg middleware.Message, clientState clientregistry.ClientState, ack func(), nack func()) {
	queryResult, err := qresult.QueryResultFromBytes([]byte(msg.Body))
	if err != nil {
		slog.Debug("While reading from output exchange", "err", err)
		nack()
		return
	}
	// Un aggregator recuperado tras una caída puede repetir su resultado.
	if gateway.registry.WasDelivered(msg.ClientID, queryResult.QueryCode) {
		slog.Debug("MD", "client", msg.ClientID, "query", queryResult.QueryCode)
		ack()
		return
	}
	if err := external.WriteQueryResult(clientState.Conn, *queryResult); err != nil {
		slog.Debug("While writing QueryResult message", "err", err)
		nack()
		return
	}
	slog.Info("[GATEWAY] Delivering query result to client", "client", msg.ClientID, "query", queryResult.QueryCode)
	delivered := gateway.registry.MarkDelivered(msg.ClientID, queryResult.QueryCode)
	if delivered >= gateway.expectedQueries {
		gateway.finishClient(clientState)
	}
	ack()
}

// finishClient avisa al cliente que no habrá más resultados y espera su confirmación.
func (gateway *Gateway) finishClient(clientState clientregistry.ClientState) {
	defer gateway.registry.Remove(clientState.ClientID)
	if err := external.WriteEOF(clientState.Conn); err != nil {
		slog.Debug("While writing EOF message", "err", err)
		return
	}
	msgType, err := external.ReadMsgCode(clientState.Conn)
	if err != nil {
		slog.Debug("While reading message type", "err", err)
		return
	}
	if msgType != external.Ack {
		slog.Debug("Unexpected message type")
	}
}
