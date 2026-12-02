package leaderelection

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

const dialTimeout = 2 * time.Second

// Direccion TCP de eleccion de un peer.
func (b *Bully) peerAddr(id int) string {
	if b.cfg.PeerAddr != nil {
		return b.cfg.PeerAddr(id)
	}
	return fmt.Sprintf("%s_%d:%s", b.cfg.PeerPrefix, id, b.cfg.Port)
}

// Abre una conexion TCP de eleccion hacia el peer, reintentando connectionAttempts veces.
func (b *Bully) connectToPeer(id int, connectionAttempts int) (net.Conn, error) {
	addr := b.peerAddr(id)
	for attempt := range connectionAttempts {
		conn, err := net.DialTimeout("tcp", addr, dialTimeout)
		if err != nil {
			if attempt < connectionAttempts-1 {
				slog.Warn(fmt.Sprintf("Retrying connection to %s...", addr))
				time.Sleep(time.Duration(b.cfg.ConnectionAttemptsDelayMs) * time.Millisecond)
			}
			continue
		}
		return conn, nil
	}
	return nil, errors.New("Could not connect to Peer")
}

// Devuelve la conexion saliente cacheada hacia el peer; si no hay una, intenta abrirla una vez.
// Permite que un peer que arranco tarde (o que volvio de una caida) se sume sin reiniciar al resto.
func (b *Bully) peerConn(id int) (net.Conn, bool) {
	if conn, ok := b.peerRegistry.GetOutgoingTCPConn(id); ok && conn != nil {
		return conn, true
	}
	conn, err := b.connectToPeer(id, 1)
	if err != nil {
		return nil, false
	}
	b.peerRegistry.UpdateOutgoingConn(id, conn)
	return conn, true
}

func (b *Bully) acceptPeerConnections() {
	for b.running.Load() {
		conn, err := b.listener.Accept()
		if err != nil {
			if !b.running.Load() {
				return
			}
			slog.Error("Error accepting peer connection", "node", b.cfg.ID, "err", err)
			return
		}

		b.peerRegistry.AddIncomingConn(conn)
		utils.SpawnWithWG(&b.wg, func() {
			b.listenPeerMsgs(conn)
		})
	}
}

func (b *Bully) tryReconnectToPeer(id int) (net.Conn, error) {
	newConn, err := b.connectToPeer(id, 1)
	if err != nil {
		return nil, err
	}
	b.peerRegistry.UpdateOutgoingConn(id, newConn)
	return newConn, nil
}

func (b *Bully) closeIncomingConn(conn net.Conn) {
	if err := conn.Close(); err != nil {
		slog.Debug("While closing Incoming Conn", "err", err)
	}
	b.peerRegistry.StopListening(conn)
}
