package leaderelection

import (
	"log/slog"
	"net"
	"sync"
)

type PeerLink struct {
	PeerId     int
	Conn       net.Conn
	WriteMutex sync.Mutex
	AckMutex   sync.Mutex
	AckCh      chan struct{} // canal para comunicar un Ack esperado para una Eleccion
}

func (p *PeerLink) WriteMsg(writeFn func(net.Conn) error) error {
	if p == nil || p.Conn == nil {
		return net.ErrClosed
	}
	p.WriteMutex.Lock()
	defer p.WriteMutex.Unlock()
	return writeFn(p.Conn)
}

func (p *PeerLink) SetAckWaiter() <-chan struct{} {
	p.AckMutex.Lock()
	defer p.AckMutex.Unlock()
	ch := make(chan struct{}, 1)
	p.AckCh = ch
	return ch
}

func (p *PeerLink) ClearAckWaiter() {
	p.AckMutex.Lock()
	defer p.AckMutex.Unlock()
	p.AckCh = nil
}

func (p *PeerLink) CancelAck() {
	p.AckMutex.Lock()
	ch := p.AckCh
	p.AckCh = nil
	p.AckMutex.Unlock()

	if ch != nil {
		close(ch)
	}
}

func (p *PeerLink) NotifyAck() {
	p.AckMutex.Lock()
	ch := p.AckCh
	p.AckCh = nil
	p.AckMutex.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (p *PeerLink) Close() {
	if err := p.Conn.Close(); err != nil {
		slog.Debug("While closing peer link conn", "err", err)
	}
}
