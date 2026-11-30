package election

import (
	"fmt"
	"log/slog"
	"net"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

// Funcion auxiliar para enviar mensaje Election a traves de una conn, a otro candidato.
// Si falla la escritura, intenta reconectarse una vez al candidato, ante la posibilidad de que
// la conexion haya quedado rota si el candidato se cayo previamente.
func (hc *HealthChecker) writeElectionWithReconnect(conn net.Conn, candidate int) (bool, error) {
	err := external.WriteElection(conn, uint32(hc.config.Id))
	if err == nil {
		return false, nil
	}
	slog.Debug("While writing Election message", "candidate", candidate, "err", err)
	if !hc.running.Load() {
		return false, nil
	}

	newConn, err := hc.tryReconnectToPeer(candidate)
	if err != nil {
		slog.Debug("Could not reconnect to candidate", "candidate", candidate, "err", err)
		return false, err
	}
	if err := external.WriteElection(newConn, uint32(hc.config.Id)); err != nil {
		slog.Debug("While writing Election message after reconnect", "candidate", candidate, "err", err)
		return true, err
	}
	return true, nil
}

// Funcion auxiliar para enviar mensaje Coordinator a traves de una conn, a otro candidato.
// Si falla la escritura, intenta reconectarse una vez al candidato, ante la posibilidad de que
// la conexion haya quedado rota si el candidato se cayo previamente.
func (hc *HealthChecker) writeCoordinatorWithReconnect(conn net.Conn, candidate int) error {
	err := external.WriteCoordinator(conn, uint32(hc.config.Id))
	if err == nil {
		return nil
	}
	slog.Debug("While writing Coordinator message", "candidate", candidate, "err", err)
	if !hc.running.Load() {
		return nil
	}

	newConn, err := hc.tryReconnectToPeer(candidate)
	if err != nil {
		slog.Debug("Could not reconnect to candidate", "candidate", candidate, "err", err)
		return err
	}
	if err := external.WriteCoordinator(newConn, uint32(hc.config.Id)); err != nil {
		slog.Debug("While writing Coordinator message after reconnect", "candidate", candidate, "err", err)
		return err
	}
	return nil
}

func (hc *HealthChecker) readMsgCodeWithReconnect(conn net.Conn, timeout time.Duration, candidate int) (external.ExternalMsgCode, error) {
	msgType, err := external.ReadMsgCodeWithDeadline(conn, timeout)
	if err == nil {
		return msgType, nil
	}
	slog.Debug("While reading vote", "candidate", candidate, "err", err)
	if !hc.running.Load() {
		return 0, err
	}
	if utils.IsTimeout(err) {
		slog.Info(fmt.Sprintf("Timeout Election Message for: ID=%d", candidate))
		return 0, err
	}
	if !utils.IsBrokenConn(err) {
		slog.Info(fmt.Sprintf("Could not collect Vote from: ID=%d", candidate))
		return 0, err
	}

	newConn, err := hc.tryReconnectToPeer(candidate)
	if err != nil {
		slog.Info(fmt.Sprintf("Could not collect Vote from: ID=%d", candidate))
		return 0, err
	}
	return external.ReadMsgCodeWithDeadline(newConn, timeout)
}
