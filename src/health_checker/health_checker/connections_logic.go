package election

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

func (m *HealthChecker) connectToPeer(id int, connectionAttempts int) (net.Conn, error) {
	peerHost := fmt.Sprintf("%s_%d", m.config.HealthCheckerPrefix, id)
	for range connectionAttempts {
		conn, err := net.Dial("tcp", peerHost+":"+m.config.ElectionPort)
		if err != nil {
			slog.Warn(fmt.Sprintf("Retrying connection to %s...", peerHost))
			time.Sleep(time.Duration(CONNECTION_ATTEMPTS_DELAY_MS) * time.Millisecond)
			continue
		}
		return conn, nil
	}
	return nil, errors.New("Could not connect to Peer")
}

func (m *HealthChecker) acceptPeerConnections() {
	for m.running.Load() {
		conn, err := m.listener.Accept()
		if err != nil {
			if !m.running.Load() {
				return
			}
			slog.Error("Error accepting peer connection", "node", m.config.Id, "err", err)
			return
		}

		m.peerRegistry.AddIncomingConn(conn)
		utils.SpawnWithWG(&m.wg, func() {
			m.listenPeerMsgs(conn)
		})
	}
}

func (m *HealthChecker) listenPeerMsgs(conn net.Conn) {
	defer m.closeIncomingConn(conn)
	for m.running.Load() {
		msgType, err := external.ReadMsgCode(conn)
		if err != nil {
			slog.Debug("While reading message type", "err", err)
			return
		}
		if msgType == external.Election {
			m.handleIncomingElection(conn)
		}
		if msgType == external.Coordinator {
			m.handleIncomingCoordinator(conn)
		}
	}
}

func (m *HealthChecker) closeIncomingConn(conn net.Conn) {
	if err := conn.Close(); err != nil {
		slog.Debug("While closing Incoming Conn", "err", err)
	}
	m.peerRegistry.StopListening(conn)
}
