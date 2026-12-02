package leaderelection

import (
	"log/slog"
	"net"
	"slices"
	"sync"
)

type PeerRegistry struct {
	mutex            sync.Mutex
	outgoingTCPConns map[int]net.Conn
	incomingConns    []net.Conn
}

func NewPeerRegistry() *PeerRegistry {
	return &PeerRegistry{
		mutex:            sync.Mutex{},
		outgoingTCPConns: map[int]net.Conn{},
		incomingConns:    []net.Conn{},
	}
}

func (registry *PeerRegistry) GetOutgoingTCPConn(id int) (net.Conn, bool) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	conn, ok := registry.outgoingTCPConns[id]
	return conn, ok
}

func (registry *PeerRegistry) GetAllOutgoingTCPConns() map[int]net.Conn {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	allConns := make(map[int]net.Conn, len(registry.outgoingTCPConns))
	for id, c := range registry.outgoingTCPConns {
		if c != nil {
			allConns[id] = c
		}
	}
	return allConns
}

func (registry *PeerRegistry) AddOutgoingTCPConn(id int, conn net.Conn) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	registry.outgoingTCPConns[id] = conn
}

func (registry *PeerRegistry) AddIncomingConn(conn net.Conn) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	registry.incomingConns = append(registry.incomingConns, conn)
}

func (registry *PeerRegistry) UpdateOutgoingConn(id int, newConn net.Conn) {
	registry.RemovePeer(id)
	registry.AddOutgoingTCPConn(id, newConn)
}

func (registry *PeerRegistry) RemovePeer(id int) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	if conn := registry.outgoingTCPConns[id]; conn != nil {
		if err := conn.Close(); err != nil {
			slog.Debug("While closing Ougoing TCP Conn")
		}
	}
	delete(registry.outgoingTCPConns, id)
}

func (registry *PeerRegistry) StopListening(conn net.Conn) {
	if conn == nil {
		return
	}
	registry.mutex.Lock()
	defer registry.mutex.Unlock()

	for i, c := range registry.incomingConns {
		if c == conn {
			registry.incomingConns = slices.Delete(registry.incomingConns, i, i+1)
			break
		}
	}
}

func (registry *PeerRegistry) ClearRegistry() {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	for _, conn := range registry.outgoingTCPConns {
		if err := conn.Close(); err != nil {
			slog.Debug("While closing outgoing TCP conn", "err", err)
		}
	}
	for _, conn := range registry.incomingConns {
		if err := conn.Close(); err != nil {
			slog.Error("While closing incoming conn", "err", err)
		}
	}
	clear(registry.outgoingTCPConns)
	clear(registry.incomingConns)
}
