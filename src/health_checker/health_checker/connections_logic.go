package election

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

func (hc *HealthChecker) connectToPeer(id int, connectionAttempts int) (net.Conn, error) {
	peerHost := fmt.Sprintf("%s_%d", hc.config.HealthCheckerPrefix, id)
	for range connectionAttempts {
		conn, err := net.Dial("tcp", peerHost+":"+hc.config.ElectionPort)
		if err != nil {
			slog.Warn(fmt.Sprintf("Retrying connection to %s...", peerHost))
			time.Sleep(time.Duration(hc.config.ConnectionAttemptsDelayMs) * time.Millisecond)
			continue
		}
		return conn, nil
	}
	return nil, errors.New("Could not connect to Peer")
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

		hc.peerRegistry.AddIncomingConn(conn)
		utils.SpawnWithWG(&hc.wg, func() {
			hc.listenPeerMsgs(conn)
		})
	}
}

func (hc *HealthChecker) tryReconnectToPeer(id int) (net.Conn, error) {
	newConn, err := hc.connectToPeer(id, 1)
	if err != nil {
		return nil, err
	}
	hc.peerRegistry.UpdateOutgoingConn(id, newConn)
	return newConn, nil
}

func (hc *HealthChecker) closeIncomingConn(conn net.Conn) {
	if err := conn.Close(); err != nil {
		slog.Debug("While closing Incoming Conn", "err", err)
	}
	hc.peerRegistry.StopListening(conn)
}
