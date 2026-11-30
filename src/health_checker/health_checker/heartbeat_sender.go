package election

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

type Target struct {
	addr *net.UDPAddr
	conn *net.UDPConn
}

// HeartbeatSender encapsula la logica del envio periodico de Heartbeats a los nodos monitoreados
// especificados. Estos Heartbeats se envian a traves de conexiones UDP.
type HeartbeatSender struct {
	id                  int
	targetHosts         []string
	targetsConn         map[string]Target
	onNodeDead          func(nodeName string)
	heartbeatPort       string
	heartbeatInterval   int
	heartbeatTimeout    int
	maxMissedHeartbeats int
	done                chan struct{}
	mutex               sync.Mutex
	wg                  sync.WaitGroup
	running             atomic.Bool
	showHeartbeatLogs   bool
}

func NewHeartbeatSender(config HealthCheckerConfig, targetHosts []string, onNodeDead func(nodeName string)) *HeartbeatSender {
	return &HeartbeatSender{
		id:                  config.Id,
		targetHosts:         targetHosts,
		heartbeatPort:       config.HeartBeatPort,
		heartbeatInterval:   config.HeartbeatIntervalSec,
		heartbeatTimeout:    config.HeartbeatTimeoutMs,
		maxMissedHeartbeats: config.MaxMissedHeartbeats,
		onNodeDead:          onNodeDead,
		showHeartbeatLogs:   config.ShowHeartbeatLogs,
	}
}

func (s *HeartbeatSender) Start() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if !s.running.CompareAndSwap(false, true) {
		return errors.New("Health Sender already running")
	}
	conns := make(map[string]Target, len(s.targetHosts))
	for _, t := range s.targetHosts {
		target, err := s.connectToTargetUDP(t)
		if err != nil {
			s.running.Store(false)
			s.closeTargetConns(conns)
			return err
		}
		conns[t] = target
	}
	s.targetsConn = conns
	s.done = make(chan struct{})

	for nodeName, targetConn := range conns {
		utils.SpawnWithWG(&s.wg, func() {
			s.sendHeartbeatsLoop(targetConn, nodeName)
		})
	}
	return nil
}

func (s *HeartbeatSender) Stop() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if !s.running.CompareAndSwap(true, false) {
		slog.Debug("Health Sender already stopped")
		return
	}
	close(s.done)
	for _, target := range s.targetsConn {
		if err := target.conn.Close(); err != nil {
			slog.Debug("While closing Health Sender Conn")
		}
	}
	s.wg.Wait()
}

// Loop principal de envio de Heartbeats.
// Cada determinado intervalo se envia un Heartbeat, con reintentos configurables.
// Si no recibe un Ack para ninguno de los reintentos, se cataloga al nodo como caido,
// y se lo señaliza como tal.
func (s *HeartbeatSender) sendHeartbeatsLoop(target Target, nodeName string) {
	ticker := time.NewTicker(time.Duration(s.heartbeatInterval) * time.Second)
	defer ticker.Stop()

	missedHeartbeats := 0
	for s.running.Load() {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			if !s.running.Load() {
				return
			}
			if err := s.attemptHeartbeat(target, nodeName); err != nil {
				missedHeartbeats++
				slog.Info(fmt.Sprintf("Missed %d heartbeats from: %s", missedHeartbeats, nodeName))
				if missedHeartbeats >= s.maxMissedHeartbeats {
					slog.Info(fmt.Sprintf("Detected Unresponsive Node: %s", nodeName))
					s.closeTarget(nodeName)
					s.onNodeDead(nodeName)
					return
				}
				continue
			}
			missedHeartbeats = 0
		}
	}
}

func (s *HeartbeatSender) attemptHeartbeat(target Target, nodeName string) error {
	addr := s.refreshTargetAddr(nodeName, target.conn)
	if addr == nil {
		return errors.New("Unresolved target address")
	}
	target.addr = addr
	return s.sendSingleHeartbeat(target, nodeName)
}

func (s *HeartbeatSender) sendSingleHeartbeat(target Target, nodeName string) error {
	heartbeatPkt := external.NewPacketUDP(uint32(s.id), external.Heartbeat)
	if err := external.SendPacketUDP(heartbeatPkt, target.conn, target.addr); err != nil {
		return err
	}
	recvPkt, remoteAddr, err := external.ReadUDPPacketWithDeadline(target.conn, time.Duration(s.heartbeatTimeout)*time.Millisecond)
	if err != nil {
		return err
	}
	if !(remoteAddr.IP.Equal(target.addr.IP) && remoteAddr.Port == target.addr.Port) {
		return errors.New("Unexpected repliant")
	}
	if recvPkt.MsgCode != external.Ack {
		return errors.New("Unexpected Message Code")
	}
	if s.showHeartbeatLogs {
		slog.Info(fmt.Sprintf("Sent Heartbeat message to: %s", nodeName))
	}
	return nil
}

// Funcion auxiliar que permite retomar el envio de Heartbeats a un nodo previamente
// caido, y posteriormente levantado.
func (s *HeartbeatSender) restartHeartbeatsFor(targetHost string) error {
	utils.WithLock(&s.mutex, func() {
		_, hadOldTarget := s.targetsConn[targetHost]
		if hadOldTarget {
			s.closeTarget(targetHost)
		}
	})

	target, err := s.connectToTargetUDP(targetHost)
	if err != nil {
		return err
	}
	utils.WithLock(&s.mutex, func() {
		s.targetsConn[targetHost] = target
	})
	utils.SpawnWithWG(&s.wg, func() {
		s.sendHeartbeatsLoop(target, targetHost)
	})
	return nil
}

func (s *HeartbeatSender) refreshTargetAddr(targetHost string, currentConn *net.UDPConn) *net.UDPAddr {
	addr, err := s.resolveAddr(targetHost)
	if err != nil || addr == nil {
		return nil
	}
	utils.WithLock(&s.mutex, func() {
		t, ok := s.targetsConn[targetHost]
		if ok && t.conn == currentConn {
			t.addr = addr
			s.targetsConn[targetHost] = t
		}
	})
	return addr
}

func (s *HeartbeatSender) resolveAddr(hostname string) (*net.UDPAddr, error) {
	addr, err := net.ResolveUDPAddr("udp", hostname+":"+s.heartbeatPort)
	if err != nil {
		return nil, err
	}
	return addr, nil
}

func (s *HeartbeatSender) closeTargetConns(targetConns map[string]Target) {
	for _, t := range targetConns {
		if err := t.conn.Close(); err != nil {
			slog.Debug("While closing Target Conn", "err", err)
		}
	}
}

func (s *HeartbeatSender) closeTarget(nodeName string) {
	utils.WithLock(&s.mutex, func() {
		t, ok := s.targetsConn[nodeName]
		if !ok {
			return
		}
		if err := t.conn.Close(); err != nil {
			slog.Debug("While closing Target Conn", "err", err)
		}
		delete(s.targetsConn, nodeName)
	})
}

func (s *HeartbeatSender) connectToTargetUDP(targetName string) (Target, error) {
	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return Target{}, err
	}
	addr, err := s.resolveAddr(targetName)
	if err != nil {
		slog.Debug(fmt.Sprintf("Could not connect to target UDP: %s. Will retry later", targetName))
		addr = nil
	}
	return Target{
		addr: addr,
		conn: conn,
	}, nil
}
