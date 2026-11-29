package persistence

import (
	"fmt"

	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

// EntryType distingue las entradas de un registro del WAL de un cliente.
type EntryType byte

const (
	// DataEntry registra un mensaje de datos ya aplicado.
	DataEntry EntryType = iota + 1
	// EOFEntry registra el EOF de un emisor.
	EOFEntry
)

// Entry es una unidad de estado. Una DataEntry reúne en una sola entrada el "visto" del
// mensaje, el delta de estado que generó y las claves a las que se envió una salida.
type Entry struct {
	Type   EntryType
	Sender uint16

	// DataEntry
	MsgID uint64
	Code  byte
	Delta []byte
	Sent  []string // una routing key por cada mensaje de salida enviado

	// EOFEntry
	Count uint64 // mensajes de datos que el emisor envió a este nodo
}

// AppendEntry codifica e al final de buf.
func AppendEntry(buf []byte, e Entry) []byte {
	buf = append(buf, byte(e.Type))
	buf = append(buf, protocol.SerializeUint32(uint32(e.Sender))...)
	switch e.Type {
	case DataEntry:
		buf = append(buf, protocol.SerializeUint64(e.MsgID)...)
		buf = append(buf, e.Code)
		buf = append(buf, protocol.SerializeUint32(uint32(len(e.Delta)))...)
		buf = append(buf, e.Delta...)
		buf = append(buf, protocol.SerializeUint32(uint32(len(e.Sent)))...)
		for _, key := range e.Sent {
			buf = append(buf, protocol.SerializeString(key)...)
		}
	case EOFEntry:
		buf = append(buf, protocol.SerializeUint64(e.Count)...)
	}
	return buf
}

// DecodeEntries decodifica el payload de un registro. Los Delta apuntan dentro de payload.
func DecodeEntries(payload []byte) ([]Entry, error) {
	var entries []Entry
	offset := 0
	for offset < len(payload) {
		entry, err := decodeEntry(payload, &offset)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func decodeEntry(data []byte, offset *int) (Entry, error) {
	var e Entry
	entryType, err := protocol.ReadByteFromBytes(data, offset)
	if err != nil {
		return e, err
	}
	e.Type = EntryType(entryType)
	sender, err := protocol.ReadUint32FromBytes(data, offset)
	if err != nil {
		return e, err
	}
	e.Sender = uint16(sender)

	switch e.Type {
	case DataEntry:
		if e.MsgID, err = protocol.ReadUint64FromBytes(data, offset); err != nil {
			return e, err
		}
		if e.Code, err = protocol.ReadByteFromBytes(data, offset); err != nil {
			return e, err
		}
		if e.Delta, err = protocol.ReadImageBytesFromBytes(data, offset); err != nil {
			return e, err
		}
		keys, err := protocol.ReadUint32FromBytes(data, offset)
		if err != nil {
			return e, err
		}
		for range keys {
			key, err := protocol.ReadStringFromBytes(data, offset)
			if err != nil {
				return e, err
			}
			e.Sent = append(e.Sent, key)
		}
	case EOFEntry:
		if e.Count, err = protocol.ReadUint64FromBytes(data, offset); err != nil {
			return e, err
		}
	default:
		return e, fmt.Errorf("unknown WAL entry type %d", entryType)
	}
	return e, nil
}
