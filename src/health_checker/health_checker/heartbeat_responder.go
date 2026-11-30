package election

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

// HeartbeatResponder encapsula la logica de la recepcion de Heartbeats y el envio de los
// Acks de respuesta. Estos Heartbeats se reciben a traves de conexiones UDP.
// Sirve tanto para utilizarse dentro los nodos monitoreados, como para los nodos peer del cluster
// de Health Checkers.
type HeartbeatResponder struct {
	name              string
	addr              *net.UDPAddr
	conn              *net.UDPConn
	onPing            func()
	done              chan struct{}
	mutex             sync.Mutex
	wg                sync.WaitGroup
	running           atomic.Bool
	showHeartbeatLogs bool
}

func NewHeartbeatResponder(name string, heartbeatPort string, showHeartbeatLogs bool, onPing func()) (*HeartbeatResponder, error) {
	addr, err := net.ResolveUDPAddr("udp", ":"+heartbeatPort)
	if err != nil {
		return nil, err
	}
	return &HeartbeatResponder{
		name:              name,
		addr:              addr,
		onPing:            onPing,
		done:              make(chan struct{}),
		mutex:             sync.Mutex{},
		showHeartbeatLogs: showHeartbeatLogs,
	}, nil
}

func (r *HeartbeatResponder) Start() error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if !r.running.CompareAndSwap(false, true) {
		return errors.New("Health Responder already running")
	}

	conn, err := net.ListenUDP("udp", r.addr)
	if err != nil {
		return err
	}
	r.conn = conn
	r.done = make(chan struct{})
	utils.SpawnWithWG(&r.wg, r.listenHeartbeatsLoop)
	return nil
}

func (r *HeartbeatResponder) Stop() {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if !r.running.CompareAndSwap(true, false) {
		slog.Debug("Health Responder already stopped")
		return
	}
	close(r.done)
	if r.conn != nil {
		if err := r.conn.Close(); err != nil {
			slog.Debug("While closing Health Responder Conn")
		}
	}
	r.wg.Wait()
}

// Loop principal de recepcion de Heartbeats.
// Cuando se recibe un Heartbeat, se lo señaliza para evitar confundir al lider por muerto.
func (r *HeartbeatResponder) listenHeartbeatsLoop() {
	for r.running.Load() {
		select {
		case <-r.done:
			return
		default:
		}
		pkt, remoteAddr, err := external.ReadUDPPacket(r.conn)
		if err != nil {
			slog.Debug("While reading UDP Packet")
			continue
		}
		if pkt.MsgCode != external.Heartbeat {
			slog.Debug("Received Unexpected message")
			continue
		}
		r.onPing()

		ackPkt := external.NewPacketUDP(r.name, external.Ack)
		if err := external.SendPacketUDP(ackPkt, r.conn, remoteAddr); err != nil {
			slog.Debug("While sending Heartbeat Ack message")
			continue
		}
		if r.showHeartbeatLogs {
			slog.Info(fmt.Sprintf("Responded Ack to Heartbeat from: %s", pkt.SenderName))
		}
	}
}
