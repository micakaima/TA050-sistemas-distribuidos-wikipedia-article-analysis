package leaderelection

import (
	"log/slog"
	"net"
	"sync"
)

type PeerRegistry struct {
	mutex     sync.Mutex
	peerLinks map[int]*PeerLink
}

func NewPeerRegistry() *PeerRegistry {
	return &PeerRegistry{
		mutex:     sync.Mutex{},
		peerLinks: make(map[int]*PeerLink),
	}
}

func (registry *PeerRegistry) SetOrReplaceLink(selfID int, peerId int, conn net.Conn, isIncoming bool) (*PeerLink, bool) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	existing, exists := registry.peerLinks[peerId]
	if exists && existing != nil {
		if !shouldReplace(selfID, peerId, isIncoming) {
			if err := conn.Close(); err != nil {
				slog.Debug("While closing new conn", "err", err)
			}
			return existing, false
		}
	}
	newLink := &PeerLink{
		PeerId: peerId,
		Conn:   conn,
	}
	registry.peerLinks[peerId] = newLink
	if exists && existing != nil {
		existing.Close()
	}
	return newLink, true
}

func (registry *PeerRegistry) GetLink(peerId int) (*PeerLink, bool) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	link, ok := registry.peerLinks[peerId]
	return link, ok
}

func (registry *PeerRegistry) GetAllPeerIds() []int {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	ids := make([]int, 0, len(registry.peerLinks))
	for id := range registry.peerLinks {
		ids = append(ids, id)
	}
	return ids
}

func (registry *PeerRegistry) RemovePeer(peerId int, link *PeerLink) {
	link.Close()
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	if current, ok := registry.peerLinks[peerId]; ok && current == link {
		delete(registry.peerLinks, peerId)
	}
}

func (registry *PeerRegistry) ClearRegistry() {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	for _, link := range registry.peerLinks {
		link.Close()
	}
	clear(registry.peerLinks)
}

func shouldReplace(selfID int, peerID int, isIncoming bool) bool {
	if peerID > selfID {
		return isIncoming
	}
	return !isIncoming
}
