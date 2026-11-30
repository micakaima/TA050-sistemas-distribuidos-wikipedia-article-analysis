package gateway

import (
	"errors"
	"fmt"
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
	controlExchange      middleware.Middleware
	active               *activeClients
	orphans              []uint64 // clientes que quedaron abiertos antes de una caída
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

	controlExchange, err := middleware.CreateControlMiddleware("", connSettings)
	if err != nil {
		columnFilterExchange.Close()
		outputExchange.Close()
		return nil, err
	}

	active, orphans, err := loadActiveClients(config.Persistence.StateDir, config.Persistence.Fsync)
	if err != nil {
		columnFilterExchange.Close()
		outputExchange.Close()
		controlExchange.Close()
		return nil, err
	}

	listener, err := net.Listen("tcp", config.ServerHost+":"+config.ServerPort)
	if err != nil {
		columnFilterExchange.Close()
		outputExchange.Close()
		controlExchange.Close()
		active.Close()
		return nil, err
	}

	heartbeatResponder, err := hc.NewHeartbeatResponder(getNodeName(config.Id), config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		columnFilterExchange.Close()
		outputExchange.Close()
		controlExchange.Close()
		active.Close()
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
		controlExchange:      controlExchange,
		active:               active,
		orphans:              orphans,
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
	gateway.abortOrphans()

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
		client := clientregistry.NewClientState(conn, uint16(gateway.id))
		// Antes de reenviar datos: si el gateway cae, al reiniciar sabrá que debe abortarlo.
		if err := gateway.active.Started(client.ClientID); err != nil {
			slog.Error("While registering active client", "err", err)
			conn.Close()
			continue
		}
		gateway.registry.Add(client)
		slog.Info("Client connected", "client", client.ClientID)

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
	if err := gateway.controlExchange.Close(); err != nil {
		slog.Debug("While closing control exchange")
	}
	if err := gateway.active.Close(); err != nil {
		slog.Debug("While closing active clients log")
	}
}

// ingestState numera los mensajes que el gateway envía por un cliente. Vive en memoria: si el
// gateway cae, el cliente no puede retomarse y se aborta (ver abortOrphans).
type ingestState struct {
	batchSeq  uint64
	sentPerCF []uint64 // mensajes de datos enviados a cada column_filter
}

func (gateway *Gateway) nodeKey() uint16 {
	return utils.NodeKey(utils.GatewayStage, gateway.id)
}

// handleClientRequest atiende la conexión del cliente hasta que termina o se corta. Cualquier
// corte antes de entregarle los resultados aborta al cliente en todo el pipeline.
func (gateway *Gateway) handleClientRequest(client clientregistry.ClientState) {
	defer client.Conn.Close()
	if err := gateway.receiveArticles(client); err != nil {
		gateway.abortClient(client.ClientID, err)
		return
	}
	// Tras el EOF el cliente solo envía el Ack final. Seguir leyendo detecta enseguida que se
	// desconectó mientras esperaba resultados.
	msgType, err := external.ReadMsgCode(client.Conn)
	if err == nil && msgType == external.Ack {
		slog.Debug("Client acknowledged the end of results", "client", client.ClientID)
		return
	}
	if err == nil {
		err = fmt.Errorf("unexpected message type %v while waiting results", msgType)
	}
	// Si el cliente ya había recibido todo, abortClient no hace nada.
	gateway.abortClient(client.ClientID, err)
}

// receiveArticles reenvía los batches del cliente hasta su EOF.
func (gateway *Gateway) receiveArticles(client clientregistry.ClientState) error {
	ingest := &ingestState{sentPerCF: make([]uint64, gateway.columnFilterAmount)}
	for {
		msgType, err := external.ReadMsgCode(client.Conn)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return errors.New("client disconnected before sending EOF")
			}
			return fmt.Errorf("reading message type: %w", err)
		}

		switch msgType {
		case external.ArticlesBatch:
			if err := gateway.handleArticlesBatch(client, ingest); err != nil {
				return fmt.Errorf("handling Articles Batch: %w", err)
			}
		case external.EOF:
			if err := gateway.handleEOF(client, ingest); err != nil {
				return fmt.Errorf("handling EOF message: %w", err)
			}
			return nil
		default:
			return fmt.Errorf("unexpected message type %v", msgType)
		}
	}
}

// abortClient saca al cliente y avisa a todos los nodos que descarten su estado. Es
// idempotente: solo actúa quien lo saca del registro.
func (gateway *Gateway) abortClient(clientID uint64, reason error) {
	client, ok := gateway.registry.Remove(clientID)
	if !ok {
		return
	}
	if err := client.Conn.Close(); err != nil {
		slog.Debug("While closing client conn", "err", err)
	}
	slog.Warn("Client lost before finishing, aborting", "client", clientID, "reason", reason)
	gateway.publishAbort(clientID)
}

// abortOrphans aborta los clientes que el gateway atendía antes de caer.
func (gateway *Gateway) abortOrphans() {
	for _, clientID := range gateway.orphans {
		slog.Warn("Client left open by a previous gateway run, aborting", "client", clientID)
		gateway.publishAbort(clientID)
	}
	gateway.orphans = nil
}

func (gateway *Gateway) publishAbort(clientID uint64) {
	abort := middleware.Message{
		ClientID: clientID,
		MsgCode:  messages.AbortCode,
		Sender:   gateway.nodeKey(),
		MsgID:    utils.DeriveMsgID(uint64(gateway.nodeKey()), clientID, uint64(messages.AbortCode)),
	}
	if err := gateway.controlExchange.Send(abort); err != nil {
		// Queda abierto en el log: se reintenta al reiniciar el gateway.
		slog.Error("While publishing Abort", "client", clientID, "err", err)
		return
	}
	if err := gateway.active.Ended(clientID); err != nil {
		slog.Error("While closing client in active clients log", "client", clientID, "err", err)
	}
	slog.Info("Abort published", "client", clientID)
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
		// Reencolarlo no sirve: el cliente ya no está. Se aborta y se descarta el resultado.
		gateway.abortClient(msg.ClientID, fmt.Errorf("writing QueryResult: %w", err))
		ack()
		return
	}
	slog.Info("[GATEWAY] Delivering query result to client", "client", msg.ClientID, "query", queryResult.QueryCode)
	delivered := gateway.registry.MarkDelivered(msg.ClientID, queryResult.QueryCode)
	if delivered >= gateway.expectedQueries {
		gateway.finishClient(clientState)
	}
	ack()
}

// finishClient da por terminado al cliente y le avisa que no habrá más resultados. Con todas
// las queries entregadas los sumideros ya cerraron al cliente: no hay estado que abortar,
// aunque falle el envío del EOF. El Ack final lo lee handleClientRequest.
func (gateway *Gateway) finishClient(clientState clientregistry.ClientState) {
	if _, ok := gateway.registry.Remove(clientState.ClientID); !ok {
		return
	}
	if err := gateway.active.Ended(clientState.ClientID); err != nil {
		slog.Error("While closing client in active clients log", "client", clientState.ClientID, "err", err)
	}
	slog.Info("Client finished", "client", clientState.ClientID)
	if err := external.WriteEOF(clientState.Conn); err != nil {
		slog.Debug("While writing EOF message", "client", clientState.ClientID, "err", err)
	}
}

func getNodeName(id int) string {
	return fmt.Sprintf("gateway_%d", id)
}
