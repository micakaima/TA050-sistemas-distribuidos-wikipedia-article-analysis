package election

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	r "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/peer_registry"
)

func (hc *HealthChecker) connectToPeer(id int, connectionAttempts int) (*r.PeerLink, bool, error) {
	peerHost := fmt.Sprintf("%s_%d", hc.config.HealthCheckerPrefix, id)
	for range connectionAttempts {
		if !hc.running.Load() {
			return nil, false, nil
		}
		conn, err := net.Dial("tcp", peerHost+":"+hc.config.ElectionPort)
		if err != nil {
			slog.Warn(fmt.Sprintf("Retrying connection to %s...", peerHost))
			time.Sleep(time.Duration(hc.config.ConnectionAttemptsDelayMs) * time.Millisecond)
			continue
		}
		if err := external.WriteHello(conn, hc.config.Id); err != nil {
			closeConn(conn)
			time.Sleep(time.Duration(hc.config.ConnectionAttemptsDelayMs) * time.Millisecond)
			continue
		}
		peerLink, accepted := hc.peerRegistry.SetOrReplaceLink(hc.config.Id, id, conn, false)
		return peerLink, accepted, nil
	}
	return nil, false, errors.New("Could not connect to Peer")
}

func (hc *HealthChecker) acceptPeerConnections() {
	for hc.running.Load() {
		conn, err := hc.listener.Accept()
		if err != nil {
			if !hc.running.Load() {
				return
			}
			slog.Error("Error accepting peer connection", "node", hc.config.Id, "err", err)
			return
		}

		utils.SpawnWithWG(&hc.wg, func() {
			peerId, err := readPeerHello(conn)
			if err != nil {
				closeConn(conn)
				slog.Debug("While doing peer handshake", "err", err)
				return
			}
			peerLink, accepted := hc.peerRegistry.SetOrReplaceLink(hc.config.Id, peerId, conn, true)
			if !accepted {
				return
			}
			hc.listenPeer(peerLink)
		})
	}
}

func readPeerHello(conn net.Conn) (int, error) {
	msgCode, err := external.ReadMsgCode(conn)
	if err != nil {
		return -1, err
	}
	if msgCode != external.Hello {
		return -1, err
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
