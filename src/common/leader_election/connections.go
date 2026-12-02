package leaderelection

import (
	r "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/leader_election/peer_registry"
	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"
)

func (m *BullyManager) connectToPeer(id int, connectionAttempts int) (*r.PeerLink, bool, error) {
	peerHost := ResolveHostName(m.config.NodePrefix, id)
	for range connectionAttempts {
		if !m.running.Load() {
			return nil, false, nil
		}
		conn, err := net.Dial("tcp", peerHost+":"+m.config.ElectionPort)
		if err != nil {
			slog.Warn(fmt.Sprintf("Retrying connection to %s...", peerHost))
			time.Sleep(time.Duration(m.config.ConnectionAttemptsDelayMs) * time.Millisecond)
			continue
		}
		if err := external.WriteHello(conn, m.config.Id); err != nil {
			closeConn(conn)
			time.Sleep(time.Duration(m.config.ConnectionAttemptsDelayMs) * time.Millisecond)
			continue
		}
		peerLink, accepted := m.peerRegistry.SetOrReplaceLink(m.config.Id, id, conn, false)
		return peerLink, accepted, nil
	}
	return nil, false, errors.New("Could not connect to Peer")
}

func (m *BullyManager) acceptPeerConnections() {
	for m.running.Load() {
		conn, err := m.listener.Accept()
		if err != nil {
			if !m.running.Load() {
				return
			}
			slog.Error("Error accepting peer connection", "node", m.config.Id, "err", err)
			return
		}

		utils.SpawnWithWG(&m.wg, func() {
			peerId, err := readPeerHello(conn)
			if err != nil {
				closeConn(conn)
				slog.Debug("While doing peer handshake", "err", err)
				return
			}
			peerLink, accepted := m.peerRegistry.SetOrReplaceLink(m.config.Id, peerId, conn, true)
			if !accepted {
				return
			}
			m.listenPeer(peerLink)
		})
	}
}

func readPeerHello(conn net.Conn) (int, error) {
	msgCode, err := external.ReadMsgCode(conn)
	if err != nil {
		return -1, err
	}
	if msgCode != external.Hello {
		return -1, errors.New("Unexpected Message Type")
	}
	peerId, err := external.ReadHello(conn)
	if err != nil {
		return -1, err
	}
	return peerId, nil
}

func closeConn(conn net.Conn) {
	if err := conn.Close(); err != nil {
		slog.Debug("While closing conn", "err", err)
	}
}
