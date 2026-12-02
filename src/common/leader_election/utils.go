package leaderelection

import (
	"errors"
	"fmt"
	"log/slog"
	"net"

	r "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/leader_election/peer_registry"
	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

func ResolveHostName(prefix string, id int) string {
	return fmt.Sprintf("%s_%d", prefix, id)
}

func (m *BullyManager) SendElectionTo(peerId int) error {
	return m.doWithReconnect(peerId, func(link *r.PeerLink) error {
		return link.WriteMsg(func(c net.Conn) error {
			return external.WriteElection(c, uint32(m.config.Id))
		})
	})
}

func (m *BullyManager) SendCoordinatorTo(peerId int) error {
	return m.doWithReconnect(peerId, func(link *r.PeerLink) error {
		return link.WriteMsg(func(c net.Conn) error {
			return external.WriteCoordinator(c, uint32(m.config.Id))
		})
	})
}

func (m *BullyManager) SendAckTo(peerId int) error {
	return m.doWithReconnect(peerId, func(link *r.PeerLink) error {
		return link.WriteMsg(func(c net.Conn) error {
			return external.WriteAck(c)
		})
	})
}

func (m *BullyManager) BroadcastCoordinator() {
	peerIds := m.peerRegistry.GetAllPeerIds()
	for _, peerId := range peerIds {
		if peerId == m.config.Id {
			continue
		}
		if err := m.SendCoordinatorTo(peerId); err != nil {
			slog.Error("Could not reach peer for Coordinator Message", "peer", peerId, "err", err)
			continue
		}
		slog.Info(fmt.Sprintf("Sent Coordinator Message to: ID=%d", peerId))
	}
}

func (m *BullyManager) doWithReconnect(peerId int, fn func(*r.PeerLink) error) error {
	if link, ok := m.peerRegistry.GetLink(peerId); ok {
		if err := fn(link); err == nil {
			return nil
		}
	}
	if !m.running.Load() {
		return nil
	}
	slog.Debug("While doing peer operation, trying reconnecting", "peer", peerId)
	newLink, accepted, err := m.connectToPeer(peerId, 1)
	if err != nil {
		return err
	}
	if accepted && newLink != nil {
		utils.SpawnWithWG(&m.wg, func() {
			m.listenPeer(newLink)
		})
	}
	targetLink, ok := m.peerRegistry.GetLink(peerId)
	if !ok || targetLink == nil {
		slog.Error("Peer link unavailable after reconnect")
		return errors.New("Peer link unavailable")
	}
	return fn(targetLink)
}
