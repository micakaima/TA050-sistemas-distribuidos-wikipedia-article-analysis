// Package pipeline implementa el comportamiento tolerante a fallas común a los workers:
// deduplicación por msg_id, barrera de EOF con conteo, persistencia con group commit,
// compactación del WAL en snapshots, IDs de salida determinísticos, recuperación y
// limpieza al cerrar cada cliente.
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

type Target struct {
	Exchange middleware.ExchangeMiddleware
	Key      string
}

type Output struct {
	Target
	Code messages.InnerMsgCode
	Body []byte
}

func NewOutput(exchange middleware.ExchangeMiddleware, key string, code messages.InnerMsgCode, payload generic.SerializableMessage) (Output, error) {
	body, err := payload.ToBytes()
	if err != nil {
		return Output{}, err
	}
	return Output{Target: Target{Exchange: exchange, Key: key}, Code: code, Body: body}, nil
}

// Replay recorre, desde disco, los datos retenidos de un cliente en orden de aplicación.
type Replay func(fn func(code messages.InnerMsgCode, body []byte) error) error

type Config struct {
	Self        uint16 // utils.NodeKey de esta réplica
	Persistence nodeconfig.Persistence
	Senders     func(clientID uint64) []uint16
	Accepts     []messages.InnerMsgCode
	// Process valida un mensaje de datos y devuelve lo que hay que enviar de inmediato.
	// Debe ser determinístico respecto de destinos y contenido.
	Process func(msg middleware.Message) ([]Output, error)
	// Retain persiste el cuerpo de cada dato para que Finish pueda recorrerlo.
	Retain bool
	// Finish arma las salidas de cierre de un cliente (opcional). Debe ser determinístico.
	Finish      func(clientID uint64, data Replay) ([]Output, error)
	EOFTargets  func(clientID uint64) []Target
	FinishState func(clientID uint64, state State) ([]Output, error)
	// NewState crea el estado vacío de un cliente en los nodos con estado (nil en los demás).
	NewState func(clientID uint64) State
	// LoadState reconstruye el estado desde un snapshot. Si es nil, el nodo no compacta.
	LoadState func(clientID uint64, snapshot []byte) (State, error)
	// OnFatal se invoca ante una falla irrecuperable. Por defecto termina el proceso para
	// que el health checker reinicie el nodo y este recupere su estado desde disco.
	OnFatal func(error)
	Control *ControlConfig
}

type ControlConfig struct {
	Name     string
	Settings middleware.ConnSettings
}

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

var checkLocks = false

// assertLocked detecta, en los tests, una función Locked llamada sin el lock.
func (n *Node) assertLocked() {
	if checkLocks && n.mu.TryLock() {
		n.mu.Unlock()
		panic("pipeline: Locked function called without holding n.mu")
	}
}

func New(config Config) (*Node, error) {
	if config.LoadState != nil && config.NewState == nil {
		return nil, fmt.Errorf("LoadState requires NewState")
	}
	if config.Retain && config.NewState != nil {
		return nil, fmt.Errorf("Retain and NewState are mutually exclusive")
	}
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
		state := n.newClientState(clientID)
		onSnapshot := func(snapshot []byte) error {
			var err error
			state, err = decodeClientState(snapshot, n.loadState(clientID))
			return err
		}
		onEntry := func(entry persistence.Entry) error { return state.replay(entry) }
		if err := n.store.Recover(clientID, onSnapshot, onEntry); err != nil {
			return fmt.Errorf("recovering client %d: %w", clientID, err)
		}
		n.clients[clientID] = state
		slog.Info("Recovered client state", "client", clientID, "snapshot_bytes", state.snapshotSize, "wal_bytes", n.store.WALSize(clientID))
	}
	return nil
}

func (n *Node) newClientState(clientID uint64) *clientState {
	if n.config.NewState == nil {
		return newClientState(nil)
	}
	return newClientState(n.config.NewState(clientID))
}

func (n *Node) loadState(clientID uint64) func([]byte) (State, error) {
	if n.config.LoadState == nil {
		return nil
	}
	return func(snapshot []byte) (State, error) { return n.config.LoadState(clientID, snapshot) }
}

func (n *Node) Start() {
	utils.WithLock(&n.mu, func() {
		for clientID := range n.clients {
			n.finishIfReadyLocked(clientID)
		}
	})
	n.stopFlush = make(chan struct{})
	n.flushDone.Add(1)
	go n.flushPeriodically(n.config.Persistence.CommitInterval, tombstonesPruneInterval(n.config.Persistence.TombstoneTTL), n.stopFlush)

	if n.control != nil {
		utils.SpawnWithWG(&n.controlDone, func() {
			if err := n.control.StartConsuming(n.HandleControl); err != nil {
				slog.Error("While consuming control queue", "err", err)
			}
		})
	}
}

func tombstonesPruneInterval(ttl time.Duration) time.Duration {
	return max(ttl/2, time.Second)
}

func (n *Node) flushPeriodically(interval, pruneInterval time.Duration, stop <-chan struct{}) {
	defer n.flushDone.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	pruneTicker := time.NewTicker(pruneInterval)
	defer pruneTicker.Stop()
	for {
		select {
		case <-ticker.C:
			utils.WithLock(&n.mu, n.committer.Flush)
		case <-pruneTicker.C:
			utils.WithLock(&n.mu, n.pruneTombstonesLocked)
		case <-stop:
			return
		}
	}
}

func (n *Node) pruneTombstonesLocked() {
	n.assertLocked()
	before := n.tombs.Len()
	if err := n.tombs.Prune(); err != nil {
		n.config.OnFatal(fmt.Errorf("pruning tombstones: %w", err))
		return
	}
	if pruned := before - n.tombs.Len(); pruned > 0 {
		slog.Info("Expired tombstones pruned", "pruned", pruned, "alive", n.tombs.Len())
	}
}

func (n *Node) Close() {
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
		state = n.newClientState(clientID)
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

	// Process y publish corren sin el lock: son lentos y no deben frenar el flush periódico.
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
	state := n.stateLocked(msg.ClientID)
	if state.acc != nil {
		if err := state.acc.Apply(msg.MsgCode, msg.Body); err != nil {
			slog.Error("While applying message to state", "client", msg.ClientID, "err", err)
			nack()
			return
		}
	}
	if state.acc != nil || n.config.Retain {
		entry.Delta = msg.Body
	}
	state.apply(entry)
	n.committer.Stage(msg.ClientID, &entry, ack)
	n.trace("MP", msg.ClientID, msg.Sender, msg.MsgID)
	n.finishIfReadyLocked(msg.ClientID)
	n.compactIfNeededLocked(msg.ClientID)
}

func (n *Node) compacts() bool {
	return !n.config.Retain && (n.config.NewState == nil || n.config.LoadState != nil)
}

func (n *Node) compactIfNeededLocked(clientID uint64) {
	n.assertLocked()
	state, ok := n.clients[clientID]
	if !ok || !n.compacts() || state.snapshotRejected {
		return
	}
	walSize := n.store.WALSize(clientID)
	if walSize == 0 || walSize < max(n.config.Persistence.SnapshotMinBytes, state.snapshotSize) {
		return
	}
	n.committer.Flush()
	snapshot, err := state.encode()
	if err != nil {
		n.config.OnFatal(fmt.Errorf("encoding snapshot of client %d: %w", clientID, err))
		return
	}
	if _, err := decodeClientState(snapshot, n.loadState(clientID)); err != nil {
		state.snapshotRejected = true
		slog.Error("Snapshot cannot be decoded, keeping the WAL", "client", clientID, "snapshot_bytes", len(snapshot), "err", err)
		return
	}
	if err := n.store.Checkpoint(clientID, snapshot); err != nil {
		n.config.OnFatal(fmt.Errorf("writing snapshot of client %d: %w", clientID, err))
		return
	}
	state.snapshotSize = int64(len(snapshot))
	slog.Info("State compacted into snapshot", "client", clientID, "wal_bytes", walSize, "snapshot_bytes", len(snapshot))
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

func (n *Node) HandleControl(msg middleware.Message, ack, nack func()) {
	if msg.MsgCode != messages.AbortCode {
		slog.Error("Received unexpected control message code", "code", msg.MsgCode)
		ack()
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.abortLocked(msg.ClientID); err != nil {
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
	var err error
	switch {
	case n.config.Finish != nil:
		outputs, err = n.config.Finish(clientID, n.replayLocked(clientID))
	case n.config.FinishState != nil:
		outputs, err = n.config.FinishState(clientID, state.acc)
	}
	if err != nil {
		return err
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

func (n *Node) trace(event string, clientID uint64, sender uint16, msgID uint64) {
	slog.Log(context.Background(), n.traceLvl, event, "client", clientID, "sender", sender, "msg_id", msgID)
}
