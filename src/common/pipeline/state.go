package pipeline

import (
	"fmt"
	"maps"
	"slices"

	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/persistence"
)

type State interface {
	Apply(code messages.InnerMsgCode, body []byte) error
}

type Snapshotter interface {
	State
	Snapshot() ([]byte, error)
}

// upstreamState es lo recibido de un emisor para un cliente.
type upstreamState struct {
	seen     map[uint64]struct{}
	eofSeen  bool
	eofCount uint64
}

// clientState es el estado en memoria de un cliente
type clientState struct {
	upstream         map[uint16]*upstreamState
	sent             map[string]uint64
	acc              State // nil en los nodos sin estado
	snapshotSize     int64
	snapshotRejected bool
}

func newClientState(acc State) *clientState {
	return &clientState{upstream: map[uint16]*upstreamState{}, sent: map[string]uint64{}, acc: acc}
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

// apply actualiza la memoria con una entrada del WAL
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

func (c *clientState) replay(entry persistence.Entry) error {
	if entry.Type == persistence.DataEntry {
		if c.hasSeen(entry.Sender, entry.MsgID) {
			return nil
		}
		if c.acc != nil {
			if err := c.acc.Apply(messages.InnerMsgCode(entry.Code), entry.Delta); err != nil {
				return fmt.Errorf("applying entry %d of sender %d: %w", entry.MsgID, entry.Sender, err)
			}
		}
	}
	c.apply(entry)
	return nil
}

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

// Formato del snapshot:
//
//	[u32 emisores] por emisor: [u32 key][u8 eofSeen][u64 eofCount][u32 vistos][u64 msg_id]...
//	[u32 claves]   por clave:  [string key][u64 enviados]
//	[u8 hayEstado] [bytes estado del worker]
func (c *clientState) encode() ([]byte, error) {
	var buf []byte
	buf = append(buf, protocol.SerializeUint32(uint32(len(c.upstream)))...)
	for _, key := range slices.Sorted(maps.Keys(c.upstream)) {
		state := c.upstream[key]
		buf = append(buf, protocol.SerializeUint32(uint32(key))...)
		buf = append(buf, boolByte(state.eofSeen))
		buf = append(buf, protocol.SerializeUint64(state.eofCount)...)
		buf = append(buf, protocol.SerializeUint32(uint32(len(state.seen)))...)
		for _, msgID := range slices.Sorted(maps.Keys(state.seen)) {
			buf = append(buf, protocol.SerializeUint64(msgID)...)
		}
	}
	buf = append(buf, protocol.SerializeUint32(uint32(len(c.sent)))...)
	for _, key := range slices.Sorted(maps.Keys(c.sent)) {
		buf = append(buf, protocol.SerializeString(key)...)
		buf = append(buf, protocol.SerializeUint64(c.sent[key])...)
	}
	if c.acc == nil {
		return append(buf, 0), nil
	}
	snapshotter, ok := c.acc.(Snapshotter)
	if !ok {
		return nil, fmt.Errorf("worker state %T cannot be snapshotted", c.acc)
	}
	accBytes, err := snapshotter.Snapshot()
	if err != nil {
		return nil, err
	}
	buf = append(buf, 1)
	return append(buf, accBytes...), nil
}

func decodeClientState(data []byte, loadState func([]byte) (State, error)) (*clientState, error) {
	c := newClientState(nil)
	offset := 0
	senders, err := protocol.ReadUint32FromBytes(data, &offset)
	if err != nil {
		return nil, err
	}
	for range senders {
		key, err := protocol.ReadUint32FromBytes(data, &offset)
		if err != nil {
			return nil, err
		}
		state := c.sender(uint16(key))
		eofSeen, err := protocol.ReadByteFromBytes(data, &offset)
		if err != nil {
			return nil, err
		}
		state.eofSeen = eofSeen == 1
		if state.eofCount, err = protocol.ReadUint64FromBytes(data, &offset); err != nil {
			return nil, err
		}
		seen, err := protocol.ReadUint32FromBytes(data, &offset)
		if err != nil {
			return nil, err
		}
		for range seen {
			msgID, err := protocol.ReadUint64FromBytes(data, &offset)
			if err != nil {
				return nil, err
			}
			state.seen[msgID] = struct{}{}
		}
	}
	keys, err := protocol.ReadUint32FromBytes(data, &offset)
	if err != nil {
		return nil, err
	}
	for range keys {
		key, err := protocol.ReadStringFromBytes(data, &offset)
		if err != nil {
			return nil, err
		}
		if c.sent[key], err = protocol.ReadUint64FromBytes(data, &offset); err != nil {
			return nil, err
		}
	}
	hasState, err := protocol.ReadByteFromBytes(data, &offset)
	if err != nil {
		return nil, err
	}
	switch {
	case hasState == 1 && loadState != nil:
		if c.acc, err = loadState(data[offset:]); err != nil {
			return nil, fmt.Errorf("decoding worker state: %w", err)
		}
	case hasState == 1 || loadState != nil:
		return nil, fmt.Errorf("snapshot state presence (%d) does not match the node configuration", hasState)
	}
	c.snapshotSize = int64(len(data))
	return c, nil
}

func boolByte(value bool) byte {
	if value {
		return 1
	}
	return 0
}
