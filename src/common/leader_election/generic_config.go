package leaderelection

type EventType int

const (
	ElectionRequestEv EventType = iota
	LeaderChangedEv
	WaitCoordinatorEv
)

// Representa eventos internos que ocurren dentro de BullyManager.
// Incluye el tipo de evento, el ID del lider anterior al evento, y el ID del lider esperado
// o detectado durante el flujo.
type Event struct {
	eventType         EventType
	prevLeader        int32
	expectedNewLeader int32
}

type BullyConfig struct {
	Id                        int
	NodePrefix                string
	NodeAmount                int
	ElectionPort              string
	ConnectionAttempts        int
	ConnectionAttemptsDelayMs int
	ElectionTimeoutSec        int
	CoordinatorTimeoutSec     int
	InitialWaitSec            int
}

// Funciones callback utilizadas por los nodos que implementan eleccion de lider internamente.
// Estas funciones encapsulan el comportamiento especifico que tendra el nodo lider / follower
// dentro del cluster.
type Hooks struct {
	NewLeaderRole   func(b *BullyManager) Role
	NewFollowerRole func(b *BullyManager, leaderID int32) Role
}

// Contrato que debe cumplir cualquier rol gestionado por BullyManager.
// Start inicia la ejecucion del rol, y Stop la detiene, esperando a que se termine de cerrar
// la actividad interna del rol, y asi evitando condiciones de carrera que puedan surgir
// durante la transicion de estado.
type Role interface {
	Start()
	Stop()
}
