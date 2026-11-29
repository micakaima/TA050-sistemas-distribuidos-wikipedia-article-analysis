package utils

import (
	"encoding/binary"
	"hash/fnv"
)

// StageCode identifica el tipo de nodo del pipeline.
type StageCode uint8

const (
	GatewayStage StageCode = iota + 1
	ColumnFilterStage
	YearFilterStage
	EnglishFilterStage
	BioFilterStage
	ImageDownloaderStage
	VocabularyExtractorStage
	YearSplitterStage
	OldArticlesAveragerStage
	AboveAverageFilterStage
	SharedWordsAggregatorStage
	PartialTopAggregatorStage
	Q1AggregatorStage
	Q2AggregatorStage
	Q3AggregatorStage
	Q4AggregatorStage
	Q5AggregatorStage
)

// NodeKey identifica una réplica concreta; viaja como emisor en cada mensaje.
func NodeKey(stage StageCode, replica int) uint16 {
	return uint16(stage)<<8 | uint16(replica)&0xFF
}

// NodeKeys devuelve las claves de las réplicas 0..amount-1 de una etapa.
func NodeKeys(stage StageCode, amount int) []uint16 {
	keys := make([]uint16, amount)
	for i := range keys {
		keys[i] = NodeKey(stage, i)
	}
	return keys
}

// DeriveMsgID calcula un ID determinístico (FNV-1a 64) a partir de sus partes. Un nodo que
// reprocesa un mensaje tras una caída genera así los mismos IDs de salida.
func DeriveMsgID(parts ...uint64) uint64 {
	h := fnv.New64a()
	var b [8]byte
	for _, part := range parts {
		binary.BigEndian.PutUint64(b[:], part)
		h.Write(b[:])
	}
	return h.Sum64()
}

// HashString reduce un string (p. ej. una routing key) para usarlo en DeriveMsgID.
func HashString(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}
