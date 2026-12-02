package leaderelection

import (
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

// La cola de eventos es con buffer a proposito: un rol emite eventos desde su propia goroutine
// mientras el loop principal puede estar en su Stop() esperando a que esa goroutine termine.
// Con una cola sin buffer, ese cruce se bloquea para siempre.
const eventBufferSize = 64

type EventType int

const (
	ElectionRequestEv EventType = iota
	LeaderChangedEv
	WaitCoordinatorEv
)

type Event struct {
	eventType         EventType
	prevLeader        int32
	expectedNewLeader int32
}

// Rol que asume el nodo mientras es lider o follower. Lo provee quien usa la eleccion.
type Role interface {
	Start()
	Stop()
}

// Hooks con los que quien usa la eleccion define que hace el nodo cuando es lider o follower.
// Los roles Candidate y WaitingCoordinator, propios de la eleccion, los maneja el Bully.
type Hooks struct {
	NewLeaderRole   func(b *Bully) Role
	NewFollowerRole func(b *Bully, leaderID int32) Role
}

type Config struct {
	ID                        int
	PeerPrefix                string // los peers se llaman <PeerPrefix>_<id>
	PeerAmount                int
	Port                      string // puerto TCP de eleccion
	ConnectionAttempts        int
	ConnectionAttemptsDelayMs int
	ElectionTimeoutSec        int
	CoordinatorTimeoutSec     int
	InitialWaitTimeSec        int
	// Si es true, Start falla si algun peer no es alcanzable al arrancar. Si es false, los
	// peers se conectan de forma perezosa (un peer caido es un peer que no vota).
	StrictPeers bool
	// Opcionales: por defecto se usa <PeerPrefix>_<id>:<Port> (util para tests en loopback).
	PeerAddr   func(id int) string
	ListenAddr string
}

// Algoritmo de eleccion de lider Bully sobre TCP, reutilizable por cualquier cluster de nodos.
// Cada nodo mantiene una conexion TCP saliente hacia cada peer, y acepta las entrantes.
//   - Un nodo que detecta que el lider cayo (lo detecta quien lo usa) llama a RequestElection.
//   - El candidato envia Election a los nodos con ID mayor; si alguno responde con Ack, espera
//     el Coordinator del que gane; si ninguno responde, se proclama lider y envia Coordinator.
//   - Al cambiar el lider, el Bully instancia el rol de lider o de follower segun los Hooks.
type Bully struct {
	cfg          Config
	hooks        Hooks
	leaderId     atomic.Int32
	listener     net.Listener
	peerRegistry *PeerRegistry
	eventCh      chan Event
	done         chan struct{}
	stopOnce     sync.Once
	wg           sync.WaitGroup
	running      atomic.Bool
}

func New(cfg Config, hooks Hooks) (*Bully, error) {
	b := &Bully{
		cfg:          cfg,
		hooks:        hooks,
		peerRegistry: NewPeerRegistry(),
		eventCh:      make(chan Event, eventBufferSize),
		done:         make(chan struct{}),
	}
	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		listenAddr = b.peerAddr(cfg.ID)
	}
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	b.listener = listener
	b.leaderId.Store(-1)
	b.running.Store(true)
	return b, nil
}

func (b *Bully) ID() int               { return b.cfg.ID }
func (b *Bully) Config() Config        { return b.cfg }
func (b *Bully) LeaderID() int32       { return b.leaderId.Load() }
func (b *Bully) IsLeader() bool        { return b.leaderId.Load() == int32(b.cfg.ID) }
func (b *Bully) Running() bool         { return b.running.Load() }
func (b *Bully) Done() <-chan struct{} { return b.done }

// Registro de conexiones hacia/desde los peers.
func (b *Bully) Registry() *PeerRegistry { return b.peerRegistry }

// Abre una conexion TCP de eleccion hacia un peer (para quien necesite hablarle directamente).
func (b *Bully) ConnectToPeer(id int, attempts int) (net.Conn, error) {
	return b.connectToPeer(id, attempts)
}

// Pide iniciar una eleccion (por ejemplo, porque quien usa el Bully detecto que el lider cayo).
func (b *Bully) RequestElection() {
	b.emitEvent(Event{eventType: ElectionRequestEv})
}

// Detiene el Bully. Es idempotente y segura de llamar desde un manejador de señales.
func (b *Bully) Stop() {
	b.stopOnce.Do(func() {
		b.running.Store(false)
		close(b.done)
		b.listener.Close()
	})
}

// Bloquea hasta que se llame a Stop. Acepta conexiones de peers, se conecta a ellos y corre el
// loop de eventos de la eleccion.
func (b *Bully) Start() error {
	defer b.listener.Close()

	utils.SpawnWithWG(&b.wg, b.acceptPeerConnections)
	for i := range b.cfg.PeerAmount {
		if i == b.cfg.ID {
			continue
		}
		conn, err := b.connectToPeer(i, b.cfg.ConnectionAttempts)
		if err != nil {
			if b.cfg.StrictPeers {
				b.Stop() // cierra el listener: sin esto el accept loop nunca termina
				b.handleShutdown()
				return err
			}
			slog.Warn(fmt.Sprintf("Peer %d unreachable at startup; will retry lazily", i))
			continue
		}
		b.peerRegistry.AddOutgoingTCPConn(i, conn)
	}

	b.run()
	b.handleShutdown()
	return nil
}

func (b *Bully) handleShutdown() {
	b.peerRegistry.ClearRegistry()
	b.wg.Wait()
}

// El nodo empieza asumiendo el rol de WaitingCoordinator.
// Esto ayuda a que, en caso de ser un nodo caido, se le pueda notificar del lider actual,
// y si no recibe ningun mensaje Coordinator en ese intervalo, lanza una eleccion.
// Tambien ayuda a que se levanten los demas nodos antes de empezar la primera eleccion.
func (b *Bully) run() {
	var currentRole Role = NewWaitingCoordinatorRole(b, -1, -1)
	currentRole.Start()
	defer func() {
		if currentRole != nil {
			currentRole.Stop()
		}
	}()
	for b.running.Load() {
		select {
		case ev := <-b.eventCh:
			currentRole = b.handleEvent(ev, currentRole)
		case <-b.done:
			return
		}
	}
}

func (b *Bully) handleEvent(ev Event, currentRole Role) Role {
	switch ev.eventType {
	case ElectionRequestEv:
		return b.handleElectionRequestEv(currentRole)
	case WaitCoordinatorEv:
		return b.handleWaitCoordinatorEv(currentRole, ev)
	case LeaderChangedEv:
		return b.handleLeaderChangedEv(currentRole)
	}
	return currentRole
}

// Procesa una peticion para iniciar una eleccion.
// Solo comienza la eleccion si el nodo no es candidato para otra eleccion.
func (b *Bully) handleElectionRequestEv(currentRole Role) Role {
	if _, isCandidate := currentRole.(*CandidateRole); isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewCandidateRole(b)
	currentRole.Start()
	return currentRole
}

// Procesa una peticion para esperar a un Coordinator inminente a llegar.
// Solo espera al Coordinator si el nodo forma parte de una eleccion actualmente.
func (b *Bully) handleWaitCoordinatorEv(currentRole Role, ev Event) Role {
	if _, isCandidate := currentRole.(*CandidateRole); !isCandidate {
		return currentRole
	}
	currentRole.Stop()
	currentRole = NewWaitingCoordinatorRole(b, ev.prevLeader, ev.expectedNewLeader)
	currentRole.Start()
	return currentRole
}

// Procesa un evento de cambio de lider, asumiendo el nuevo rol correspondiente.
func (b *Bully) handleLeaderChangedEv(currentRole Role) Role {
	currentRole.Stop()
	newLeader := b.leaderId.Load()
	if int(newLeader) == b.cfg.ID {
		currentRole = b.hooks.NewLeaderRole(b)
	} else {
		currentRole = b.hooks.NewFollowerRole(b, newLeader)
	}
	currentRole.Start()
	return currentRole
}

// Escucha mensajes entrantes relacionados con la eleccion de lider.
func (b *Bully) listenPeerMsgs(conn net.Conn) {
	defer b.closeIncomingConn(conn)
	for b.running.Load() {
		msgType, err := external.ReadMsgCode(conn)
		if err != nil {
			slog.Debug("While reading message type", "err", err)
			return
		}
		if msgType == external.Election {
			b.handleIncomingElection(conn)
		}
		if msgType == external.Coordinator {
			b.handleIncomingCoordinator(conn)
		}
	}
}

// Ante la llegada de un mensaje de Election:
//   - Si el ID del nodo es mayor al ID propuesto del candidato, responde con Ack.
//   - Si por encima de lo anterior, el nodo es el lider actual, envia un Coordinator con su
//     propio ID al emisor original.
func (b *Bully) handleIncomingElection(conn net.Conn) {
	candidateId, err := external.ReadElection(conn)
	if err != nil {
		slog.Debug("While reading election message", "err", err)
		return
	}
	if uint32(b.cfg.ID) > candidateId {
		if err := external.WriteAck(conn); err != nil {
			slog.Debug("While writing Election Ack message", "err", err)
			return
		}
		slog.Info(fmt.Sprintf("Responded Ack for Election Msg from: ID=%d", candidateId))
		if b.leaderId.Load() == int32(b.cfg.ID) {
			connToNotify, ok := b.peerConn(int(candidateId))
			if !ok {
				return
			}
			if err := b.writeCoordinatorWithReconnect(connToNotify, int(candidateId)); err != nil {
				slog.Debug("While writing Coordinator message", "err", err)
			}
			return
		}
		b.RequestElection()
	}
}

// Ante la llegada de un mensaje Coordinator, se señaliza el evento de nuevo lider.
func (b *Bully) handleIncomingCoordinator(conn net.Conn) {
	newLeader, err := external.ReadCoordinator(conn)
	if err != nil {
		slog.Debug("While reading Coordinator message", "err", err)
		return
	}
	slog.Info(fmt.Sprintf("Received Coordinator Message. New leader: %d", newLeader))
	b.signalNewLeader(int32(newLeader))
}

// Envia mensajes Coordinator a todos los nodos, postulandose a si mismo.
func (b *Bully) broadcastCoordinator() {
	for id := range b.cfg.PeerAmount {
		if id == b.cfg.ID {
			continue
		}
		conn, ok := b.peerConn(id)
		if !ok {
			slog.Debug("Could not reach peer for Coordinator Message", "peer", id)
			continue
		}
		if err := b.writeCoordinatorWithReconnect(conn, id); err != nil {
			slog.Debug("Could not reach peer for Coordinator Message", "err", err)
			continue
		}
		slog.Info(fmt.Sprintf("Sent Coordinator Message to: ID=%d", id))
	}
}

func (b *Bully) signalNewLeader(id int32) {
	b.leaderId.Store(id)
	b.emitEvent(Event{eventType: LeaderChangedEv})
}

func (b *Bully) emitEvent(ev Event) {
	if !b.running.Load() {
		return
	}
	select {
	case b.eventCh <- ev:
	case <-b.done:
	}
}
