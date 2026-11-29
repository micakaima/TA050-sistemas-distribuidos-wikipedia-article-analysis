package pipeline

import "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/persistence"

// upstreamState es lo recibido de un emisor para un cliente.
type upstreamState struct {
	seen     map[uint64]struct{} // msg_id de datos ya aplicados
	eofSeen  bool
	eofCount uint64
}

// clientState es el estado en memoria de un cliente; se reconstruye completo desde su WAL.
type clientState struct {
	upstream map[uint16]*upstreamState
	sent     map[string]uint64 // mensajes de datos enviados por routing key
}

func newClientState() *clientState {
	return &clientState{upstream: map[uint16]*upstreamState{}, sent: map[string]uint64{}}
}

func (c *clientState) sender(key uint16) *upstreamState {
	state, ok := c.upstream[key]
	if !ok {
		state = &upstreamState{seen: map[uint64]struct{}{}}
		c.upstream[key] = state
	}
	return state
}

func (c *clientState) hasSeen(sender uint16, msgID uint64) bool {
	state, ok := c.upstream[sender]
	if !ok {
		return false
	}
	_, seen := state.seen[msgID]
	return seen
}

// apply actualiza la memoria con una entrada del WAL (en vivo y durante la recuperación).
func (c *clientState) apply(entry persistence.Entry) {
	state := c.sender(entry.Sender)
	switch entry.Type {
	case persistence.DataEntry:
		state.seen[entry.MsgID] = struct{}{}
		for _, key := range entry.Sent {
			c.sent[key]++
		}
	case persistence.EOFEntry:
		state.eofSeen = true
		state.eofCount = entry.Count
	}
}

// ready indica si llegó el EOF de cada emisor esperado y se procesaron exactamente
// los mensajes de datos que cada uno anunció.
func (c *clientState) ready(expected []uint16) bool {
	if len(expected) == 0 {
		return false
	}
	for _, key := range expected {
		state, ok := c.upstream[key]
		if !ok || !state.eofSeen || uint64(len(state.seen)) != state.eofCount {
			return false
		}
	}
	return true
}
