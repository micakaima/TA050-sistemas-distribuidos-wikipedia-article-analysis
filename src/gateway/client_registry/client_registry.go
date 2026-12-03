package clientregistry

import (
	"net"
	"sync"

	qresults "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

type ClientState struct {
	Conn     net.Conn
	ClientID uint64
	// delivered son las queries ya enviadas al cliente.
	delivered map[qresults.QueryResultCode]bool
}

type ClientRegistry struct {
	mutex   sync.Mutex
	clients map[uint64]ClientState
}

func NewClientState(conn net.Conn, gatewayID uint16) ClientState {
	clientId := utils.GenerateClientId(gatewayID)
	return ClientState{
		Conn:      conn,
		ClientID:  clientId,
		delivered: map[qresults.QueryResultCode]bool{},
	}
}

func NewClientRegistry() ClientRegistry {
	return ClientRegistry{
		mutex:   sync.Mutex{},
		clients: map[uint64]ClientState{},
	}
}

func (registry *ClientRegistry) Get(id uint64) (ClientState, bool) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	client, ok := registry.clients[id]
	return client, ok
}

func (registry *ClientRegistry) Add(client ClientState) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	registry.clients[client.ClientID] = client
}

// Remove saca al cliente e indica si seguía registrado. Solo una llamada por cliente
// devuelve true: decide si el cliente terminó bien o se aborta.
func (registry *ClientRegistry) Remove(id uint64) (ClientState, bool) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	client, ok := registry.clients[id]
	delete(registry.clients, id)
	return client, ok
}

func (registry *ClientRegistry) WithLock(action func(map[uint64]ClientState)) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	action(registry.clients)
}

// WasDelivered indica si el cliente ya recibió el resultado de la query.
func (registry *ClientRegistry) WasDelivered(id uint64, query qresults.QueryResultCode) bool {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	return registry.clients[id].delivered[query]
}

// MarkDelivered registra la entrega y devuelve cuántas queries distintas recibió el cliente.
func (registry *ClientRegistry) MarkDelivered(id uint64, query qresults.QueryResultCode) int {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	client, ok := registry.clients[id]
	if !ok {
		return 0
	}
	client.delivered[query] = true
	return len(client.delivered)
}
