package election

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
)

const resolveTimeout = 500 * time.Millisecond

type Target struct {
	addr *net.UDPAddr
	conn *net.UDPConn
}

// HeartbeatSender encapsula la logica del envio periodico de Heartbeats a los nodos monitoreados
// especificados. Estos Heartbeats se envian a traves de conexiones UDP.
type HeartbeatSender struct {
	name                string
	healthCheckerPrefix string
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
	senderName := fmt.Sprintf("%s_%d", config.HealthCheckerPrefix, config.Id)
	return &HeartbeatSender{
		name:                senderName,
		healthCheckerPrefix: config.HealthCheckerPrefix,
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
		return fmt.Errorf(HSAlreadyRunning)
	}
	conns := make(map[string]Target, len(s.targetHosts))
	for _, t := range s.targetHosts {
		target, err := newTarget()
		if err != nil {
			s.running.Store(false)
			s.closeTargetConns(conns)
			return err
		}
		conns[t] = target
	}
	s.targetsConn = conns
	s.done = make(chan struct{})

	for nodeName, target := range conns {
		utils.SpawnWithWG(&s.wg, func() {
			s.sendHeartbeatsLoop(target, nodeName)
		})
	}
	return nil
}

func (s *HeartbeatSender) Stop() {
	s.mutex.Lock()
	if !s.running.CompareAndSwap(true, false) {
		s.mutex.Unlock()
		slog.Debug("Health Sender already stopped")
		return
	}
	close(s.done)
	s.closeTargetConns(s.targetsConn)
	clear(s.targetsConn)
	s.mutex.Unlock()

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
	for {
		ok := s.beat(&target, nodeName)
		if s.isStopped() {
			return
		}
		if ok {
			missedHeartbeats = 0
		} else {
			missedHeartbeats++
			slog.Info(fmt.Sprintf("[LEADER] Missed %d heartbeats from: %s", missedHeartbeats, nodeName))
			if missedHeartbeats >= s.maxMissedHeartbeats {
				s.declareNodeDead(nodeName)
				return
			}
		}

		select {
		case <-s.done:
			return
		case <-ticker.C:
		}
	}
}

// Envia un Heartbeat a un target.
// Si el heartbeat falla, se invalida su addr para volver a resolverla en la siguiente
// iteracion. Esto es porque docker puede reasignar y reutilizar direcciones IPs entre
// nodos caidos.
func (s *HeartbeatSender) beat(target *Target, nodeName string) bool {
	if target.addr == nil {
		addr, err := s.resolveAddr(nodeName)
		if err != nil {
			slog.Debug("Could not resolve heartbeat target", "node", nodeName, "err", err)
			return false
		}
		target.addr = addr
	}
	if err := s.sendSingleHeartbeat(*target, nodeName); err != nil {
		target.addr = nil
		return false
	}
	return true
}

func (s *HeartbeatSender) declareNodeDead(nodeName string) {
	slog.Info(fmt.Sprintf("[LEADER] Detected Unresponsive Node: %s", nodeName))
	utils.WithLock(&s.mutex, func() {
		s.closeTarget(nodeName)
	})
	s.onNodeDead(nodeName)
}

func (s *HeartbeatSender) sendSingleHeartbeat(target Target, nodeName string) error {
	heartbeatPkt := external.NewPacketUDP(s.name, external.Heartbeat)
	if err := external.SendPacketUDP(heartbeatPkt, target.conn, target.addr); err != nil {
		return err
	}
	recvPkt, remoteAddr, err := external.ReadUDPPacketWithDeadline(target.conn, time.Duration(s.heartbeatTimeout)*time.Millisecond)
	if err != nil {
		return err
	}
	if !(remoteAddr.IP.Equal(target.addr.IP) && remoteAddr.Port == target.addr.Port) || !(recvPkt.SenderName == nodeName) {
		return fmt.Errorf(UnexpectedRepliant)
	}
	if recvPkt.MsgCode != external.Ack {
		return fmt.Errorf(UnexpectedMsgCode)
	}
	if s.showHeartbeatLogs {
		slog.Info(fmt.Sprintf("[LEADER] Sent Heartbeat message to: %s", nodeName))
	}
	return nil
}

// Funcion auxiliar que permite retomar el envio de Heartbeats a un nodo previamente
// caido y posteriormente levantado.
func (s *HeartbeatSender) restartHeartbeatsFor(targetHost string) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if !s.running.Load() {
		return nil
	}
	s.closeTarget(targetHost)
	target, err := newTarget()
	if err != nil {
		return err
	}
	s.targetsConn[targetHost] = target
	utils.SpawnWithWG(&s.wg, func() {
		s.sendHeartbeatsLoop(target, targetHost)
	})
	return nil
}

func (s *HeartbeatSender) isStopped() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (s *HeartbeatSender) resolveAddr(hostname string) (*net.UDPAddr, error) {
	ctx, cancel := context.WithTimeout(context.Background(), resolveTimeout)
	defer cancel()

	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip4", hostname)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf(NoIPv4Address)
	}
	return net.ResolveUDPAddr("udp", net.JoinHostPort(ips[0].String(), s.heartbeatPort))
}

func (s *HeartbeatSender) closeTargetConns(targetConns map[string]Target) {
	for _, t := range targetConns {
		if err := t.conn.Close(); err != nil {
			slog.Debug("While closing Target Conn", "err", err)
		}
	}
}

func (s *HeartbeatSender) closeTarget(nodeName string) {
	t, ok := s.targetsConn[nodeName]
	if !ok {
		return
	}
	if err := t.conn.Close(); err != nil {
		slog.Debug("While closing Target Conn", "err", err)
	}
	delete(s.targetsConn, nodeName)
}

func newTarget() (Target, error) {
	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return Target{}, err
	}
	return Target{conn: conn}, nil
}
