package election

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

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

func (m *HealthChecker) tryReconnectToPeer(id int) (net.Conn, error) {
	newConn, err := m.connectToPeer(id, 1)
	if err != nil {
		return nil, err
	}
	m.peerRegistry.UpdateOutgoingConn(id, newConn)
	return newConn, nil
}

func (m *HealthChecker) closeIncomingConn(conn net.Conn) {
	if err := conn.Close(); err != nil {
		slog.Debug("While closing Incoming Conn", "err", err)
	}
	m.peerRegistry.StopListening(conn)
}
