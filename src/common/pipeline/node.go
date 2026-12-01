// Package pipeline implementa el comportamiento tolerante a fallas común a los workers:
// deduplicación por msg_id, barrera de EOF con conteo, persistencia con group commit,
// IDs de salida determinísticos, recuperación y limpieza al cerrar cada cliente.
package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	generic "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/generic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/persistence"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

// eofSubIndex distingue el ID de un EOF de los IDs de los mensajes de cierre.
const eofSubIndex = ^uint64(0)

// Target es un destino de salida.
type Target struct {
	Exchange middleware.ExchangeMiddleware
	Key      string
}

// Output es un mensaje de datos a publicar.
type Output struct {
	Target
	Code messages.InnerMsgCode
	Body []byte
}

// NewOutput serializa payload como mensaje de datos para el destino.
func NewOutput(exchange middleware.ExchangeMiddleware, key string, code messages.InnerMsgCode, payload generic.SerializableMessage) (Output, error) {
	body, err := payload.ToBytes()
	if err != nil {
		return Output{}, err
	}
	return Output{Target: Target{Exchange: exchange, Key: key}, Code: code, Body: body}, nil
}

// Replay recorre, desde disco, los datos retenidos de un cliente en orden de aplicación.
type Replay func(fn func(code messages.InnerMsgCode, body []byte) error) error

// Config describe el comportamiento particular de un worker.
type Config struct {
	Self        uint16 // utils.NodeKey de esta réplica
	Persistence nodeconfig.Persistence
	// Senders devuelve los emisores cuyo EOF hace falta para cerrar un cliente.
	Senders func(clientID uint64) []uint16
	// Accepts son los códigos de mensajes de datos válidos.
	Accepts []messages.InnerMsgCode
	// Process valida un mensaje de datos y devuelve lo que hay que enviar de inmediato.
	// Debe ser determinístico respecto de destinos y contenido.
	Process func(msg middleware.Message) ([]Output, error)
	// Retain persiste el cuerpo de cada dato para que Finish pueda recorrerlo.
	Retain bool
	// Finish arma las salidas de cierre de un cliente (opcional). Debe ser determinístico.
	Finish func(clientID uint64, data Replay) ([]Output, error)
	// EOFTargets son los destinos que reciben el EOF al cerrar un cliente.
	EOFTargets func(clientID uint64) []Target
	// OnFatal se invoca ante una falla irrecuperable. Por defecto termina el proceso para
	// que el health checker reinicie el nodo y este recupere su estado desde disco.
	OnFatal func(error)
	// Control, si no es nil, suscribe el nodo al exchange de control para recibir los
	// Abort de clientes desconectados.
	Control *ControlConfig
}

// ControlConfig identifica la cola de control de la réplica.
type ControlConfig struct {
	// Name distingue a la réplica (p. ej. su routing key de entrada); la cola es control.<Name>.
	Name     string
	Settings middleware.ConnSettings
}

// Node aplica el protocolo de tolerancia a fallas sobre un worker.
type Node struct {
	config    Config
	mu        sync.Mutex
	clients   map[uint64]*clientState
	store     *persistence.ClientStore
	tombs     *persistence.Tombstones
	committer *persistence.Committer
	traceLvl  slog.Level

	stopFlush chan struct{}
	flushDone sync.WaitGroup

	control     middleware.Middleware
	controlDone sync.WaitGroup
}

// Convención de lock: las funciones privadas con sufijo Locked requieren n.mu tomado y no
// lo toman; las demás no deben llamarse con el lock tomado. clients, store, tombs y
// committer solo se tocan desde funciones Locked.

// checkLocks activa en los tests la verificación de assertLocked.
var checkLocks = false

// assertLocked detecta, en los tests, una función Locked llamada sin el lock. Si otro
// goroutine lo tiene tomado no detecta nada, pero nunca da un falso positivo.
func (n *Node) assertLocked() {
	if checkLocks && n.mu.TryLock() {
		n.mu.Unlock()
		panic("pipeline: Locked function called without holding n.mu")
	}
}

// New recupera el estado persistido del nodo.
func New(config Config) (*Node, error) {
	if config.OnFatal == nil {
		config.OnFatal = func(err error) {
			slog.Error("Fatal state error, terminating to recover from disk", "err", err)
			os.Exit(1)
		}
	}
	pc := config.Persistence
	tombs, err := persistence.LoadTombstones(pc.StateDir, pc.Fsync, pc.TombstoneTTL)
	if err != nil {
		return nil, fmt.Errorf("loading tombstones: %w", err)
	}
	store, err := persistence.NewClientStore(pc.StateDir, pc.Fsync)
	if err != nil {
		return nil, fmt.Errorf("opening state directory: %w", err)
	}

	n := &Node{
		config:   config,
		clients:  map[uint64]*clientState{},
		store:    store,
		tombs:    tombs,
		traceLvl: slog.LevelDebug,
	}
	if pc.TraceMessages {
		n.traceLvl = slog.LevelInfo
	}
	n.committer = persistence.NewCommitter(store, pc.CommitBatchSize, config.OnFatal)

	if err := n.recover(); err != nil {
		return nil, err
	}
	if config.Control != nil {
		queue := middleware.ControlQueueName(config.Control.Name)
		if n.control, err = middleware.CreateControlMiddleware(queue, config.Control.Settings); err != nil {
			n.store.Close()
			_ = n.tombs.Close()
			return nil, fmt.Errorf("creating control queue %s: %w", queue, err)
		}
	}
	return n, nil
}

// recover corre en New, antes de que exista concurrencia: no necesita el lock.
func (n *Node) recover() error {
	clients, err := n.store.Clients()
	if err != nil {
		return fmt.Errorf("listing persisted clients: %w", err)
	}
	for _, clientID := range clients {
		if n.tombs.Has(clientID) {
			// El nodo cayó entre cerrar el cliente y borrar sus archivos.
			if err := n.store.Delete(clientID); err != nil {
				return err
			}
			continue
		}
		state := newClientState()
		if err := n.store.Recover(clientID, state.apply); err != nil {
			return fmt.Errorf("recovering client %d: %w", clientID, err)
		}
		n.clients[clientID] = state
		slog.Info("Recovered client state", "client", clientID)
	}
	return nil
}

// Start cierra los clientes que quedaron completos antes de una caída e inicia el flush
// periódico. Debe llamarse antes de empezar a consumir.
func (n *Node) Start() {
	utils.WithLock(&n.mu, func() {
		for clientID := range n.clients {
			n.finishIfReadyLocked(clientID)
		}
	})
	n.stopFlush = make(chan struct{})
	n.flushDone.Add(1)
	go n.flushPeriodically(n.config.Persistence.CommitInterval, n.stopFlush)

	if n.control != nil {
		utils.SpawnWithWG(&n.controlDone, func() {
			if err := n.control.StartConsuming(n.HandleControl); err != nil {
				slog.Error("While consuming control queue", "err", err)
			}
		})
	}
}

// flushPeriodically persiste y ackea lo pendiente cada interval, aunque no se complete un lote.
func (n *Node) flushPeriodically(interval time.Duration, stop <-chan struct{}) {
	defer n.flushDone.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			utils.WithLock(&n.mu, n.committer.Flush)
		case <-stop:
			return
		}
	}
}

// Close persiste y ackea lo pendiente. Debe llamarse antes de cerrar las conexiones.
func (n *Node) Close() {
	// Sin el lock: el consumo de control y el flush periódico pueden estar esperándolo.
	// Cerrar el canal termina el consumo de control (no queda un consumer tag sin cancelar).
	if n.control != nil {
		if err := n.control.Close(); err != nil {
			slog.Error("While closing control queue", "err", err)
		}
		n.controlDone.Wait()
		n.control = nil
	}
	if n.stopFlush != nil {
		close(n.stopFlush)
		n.flushDone.Wait()
		n.stopFlush = nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.committer.Flush()
	n.store.Close()
	if err := n.tombs.Close(); err != nil {
		slog.Error("While closing tombstones", "err", err)
	}
}

// Handle procesa un mensaje entrante. El ack se difiere hasta que su efecto está en disco.
func (n *Node) Handle(msg middleware.Message, ack, nack func()) {
	n.trace("MR", msg.ClientID, msg.Sender, msg.MsgID)
	switch {
	case msg.MsgCode == messages.EOFCode:
		n.handleEOF(msg, ack, nack)
	case slices.Contains(n.config.Accepts, msg.MsgCode):
		n.handleData(msg, ack, nack)
	default:
		slog.Error("Received unexpected inner message code", "code", msg.MsgCode)
		nack()
	}
}

// isDuplicateLocked: un cliente terminado descarta todo mensaje tardío.
func (n *Node) isDuplicateLocked(msg middleware.Message) bool {
	n.assertLocked()
	if n.tombs.Has(msg.ClientID) {
		return true
	}
	state, ok := n.clients[msg.ClientID]
	return ok && state.hasSeen(msg.Sender, msg.MsgID)
}

func (n *Node) stateLocked(clientID uint64) *clientState {
	n.assertLocked()
	state, ok := n.clients[clientID]
	if !ok {
		state = newClientState()
		n.clients[clientID] = state
	}
	return state
}

func (n *Node) discardLocked(msg middleware.Message, ack func()) bool {
	n.assertLocked()
	if !n.isDuplicateLocked(msg) {
		return false
	}
	slog.Info("MD", "client", msg.ClientID, "sender", msg.Sender, "msg_id", msg.MsgID)
	n.committer.Stage(msg.ClientID, nil, ack)
	return true
}

func (n *Node) handleData(msg middleware.Message, ack, nack func()) {
	n.mu.Lock()
	discarded := n.discardLocked(msg, ack)
	n.mu.Unlock()
	if discarded {
		return
	}

	// Sin el lock: el procesamiento puede ser lento y el flush periódico debe seguir.
	var outputs []Output
	if n.config.Process != nil {
		var err error
		if outputs, err = n.config.Process(msg); err != nil {
			slog.Error("While processing message", "client", msg.ClientID, "err", err)
			nack()
			return
		}
	}

	entry := persistence.Entry{Type: persistence.DataEntry, Sender: msg.Sender, MsgID: msg.MsgID, Code: byte(msg.MsgCode)}
	if n.config.Retain {
		entry.Delta = msg.Body
	}
	perKey := map[string]uint64{}
	for _, out := range outputs {
		id := utils.DeriveMsgID(uint64(msg.Sender), msg.MsgID, utils.HashString(out.Key), perKey[out.Key])
		perKey[out.Key]++
		if err := n.publish(msg.ClientID, out.Target, out.Code, out.Body, id); err != nil {
			slog.Error("While sending message", "client", msg.ClientID, "key", out.Key, "err", err)
			nack()
			return
		}
		entry.Sent = append(entry.Sent, out.Key)
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.discardLocked(msg, ack) {
		return
	}
	n.stateLocked(msg.ClientID).apply(entry)
	n.committer.Stage(msg.ClientID, &entry, ack)
	n.trace("MP", msg.ClientID, msg.Sender, msg.MsgID)
	n.finishIfReadyLocked(msg.ClientID)
}

func (n *Node) handleEOF(msg middleware.Message, ack, nack func()) {
	eof, err := messages.EofMsgFromBytes(msg.Body)
	if err != nil {
		slog.Error("While reading EOF message", "client", msg.ClientID, "err", err)
		nack()
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.tombs.Has(msg.ClientID) {
		n.committer.Stage(msg.ClientID, nil, ack)
		return
	}
	entry := persistence.Entry{Type: persistence.EOFEntry, Sender: msg.Sender, Count: eof.DataCount}
	n.stateLocked(msg.ClientID).apply(entry)
	n.committer.Stage(msg.ClientID, &entry, ack)
	slog.Debug("Received EOF", "client", msg.ClientID, "sender", msg.Sender, "data_count", eof.DataCount)
	n.finishIfReadyLocked(msg.ClientID)
}

// HandleControl procesa un mensaje del exchange de control. Un Abort descarta el estado del
// cliente y deja su tombstone, así sus mensajes en vuelo se descartan al llegar. Es idempotente.
func (n *Node) HandleControl(msg middleware.Message, ack, nack func()) {
	if msg.MsgCode != messages.AbortCode {
		slog.Error("Received unexpected control message code", "code", msg.MsgCode)
		ack()
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.abortLocked(msg.ClientID); err != nil {
		// Sin ack: tras el reinicio el broker reentrega el Abort.
		n.config.OnFatal(fmt.Errorf("aborting client %d: %w", msg.ClientID, err))
		return
	}
	ack()
}

func (n *Node) abortLocked(clientID uint64) error {
	n.assertLocked()
	if n.tombs.Has(clientID) {
		slog.Debug("Abort of an already closed client", "client", clientID)
		return nil
	}
	// Lo pendiente del cliente se escribe y se ackea antes de borrar su directorio; si no,
	// un flush posterior lo volvería a crear.
	n.committer.Flush()
	if err := n.tombs.Add(clientID); err != nil {
		return err
	}
	if err := n.store.Delete(clientID); err != nil {
		return err
	}
	_, hadState := n.clients[clientID]
	delete(n.clients, clientID)
	slog.Info("Client aborted, state removed", "client", clientID, "had_state", hadState)
	return nil
}

// finishIfReadyLocked primero persiste todo lo del cliente, emite las salidas
// de cierre y los EOF, y recién entonces lo da por terminado y borra su estado. Si el nodo
// cae en el medio, al reiniciar repite el cierre con los mismos IDs.
func (n *Node) finishIfReadyLocked(clientID uint64) {
	n.assertLocked()
	state, ok := n.clients[clientID]
	if !ok || !state.ready(n.config.Senders(clientID)) {
		return
	}
	n.committer.Flush()
	if err := n.finishLocked(clientID, state); err != nil {
		n.config.OnFatal(fmt.Errorf("finishing client %d: %w", clientID, err))
	}
}

func (n *Node) finishLocked(clientID uint64, state *clientState) error {
	n.assertLocked()
	var outputs []Output
	if n.config.Finish != nil {
		var err error
		if outputs, err = n.config.Finish(clientID, n.replayLocked(clientID)); err != nil {
			return err
		}
	}

	self := uint64(n.config.Self)
	perKey := map[string]uint64{}
	for _, out := range outputs {
		id := utils.DeriveMsgID(self, clientID, utils.HashString(out.Key), perKey[out.Key])
		perKey[out.Key]++
		if err := n.publish(clientID, out.Target, out.Code, out.Body, id); err != nil {
			return err
		}
	}

	for _, target := range n.config.EOFTargets(clientID) {
		eof := messages.EofMsg{DataCount: state.sent[target.Key] + perKey[target.Key]}
		body, err := eof.ToBytes()
		if err != nil {
			return err
		}
		id := utils.DeriveMsgID(self, clientID, utils.HashString(target.Key), eofSubIndex)
		if err := n.publish(clientID, target, messages.EOFCode, body, id); err != nil {
			return err
		}
	}

	if err := n.tombs.Add(clientID); err != nil {
		return err
	}
	if err := n.store.Delete(clientID); err != nil {
		return err
	}
	delete(n.clients, clientID)
	slog.Info("Client finished, state removed", "client", clientID)
	return nil
}

// replayLocked devuelve un Replay que también debe usarse con el lock tomado.
func (n *Node) replayLocked(clientID uint64) Replay {
	return func(fn func(code messages.InnerMsgCode, body []byte) error) error {
		n.assertLocked()
		return n.store.Replay(clientID, func(entry persistence.Entry) error {
			if entry.Type != persistence.DataEntry {
				return nil
			}
			return fn(messages.InnerMsgCode(entry.Code), entry.Delta)
		})
	}
}

func (n *Node) publish(clientID uint64, target Target, code messages.InnerMsgCode, body []byte, msgID uint64) error {
	msg := middleware.Message{ClientID: clientID, MsgCode: code, Body: body, Sender: n.config.Self, MsgID: msgID}
	if err := target.Exchange.SendToKey(msg, target.Key); err != nil {
		return err
	}
	n.trace("ME", clientID, n.config.Self, msgID)
	return nil
}

// trace registra MR (recibido), MP (procesado) y ME (enviado).
func (n *Node) trace(event string, clientID uint64, sender uint16, msgID uint64) {
	slog.Log(context.Background(), n.traceLvl, event, "client", clientID, "sender", sender, "msg_id", msgID)
}
