package partialtopaggregator

import (
	"maps"
	"slices"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

type countsState struct {
	counts map[string]uint32
}

func newCountsState(uint64) pipeline.State {
	return &countsState{counts: map[string]uint32{}}
}

// Snapshot: [u32 palabras] y por palabra [string][u32 count], ordenadas.
func loadCountsState(_ uint64, snapshot []byte) (pipeline.State, error) {
	offset := 0
	words, err := protocol.ReadUint32FromBytes(snapshot, &offset)
	if err != nil {
		return nil, err
	}
	state := &countsState{counts: make(map[string]uint32, words)}
	for range words {
		word, err := protocol.ReadStringFromBytes(snapshot, &offset)
		if err != nil {
			return nil, err
		}
		if state.counts[word], err = protocol.ReadUint32FromBytes(snapshot, &offset); err != nil {
			return nil, err
		}
	}
	return state, nil
}

func (s *countsState) Apply(_ messages.InnerMsgCode, body []byte) error {
	candidates, err := messages.PartialTopCandidateBatchFromBytes(body)
	if err != nil {
		return err
	}
	for _, candidate := range candidates.Items {
		s.counts[candidate.Word]++
	}
	return nil
}

func (s *countsState) Snapshot() ([]byte, error) {
	buf := protocol.SerializeUint32(uint32(len(s.counts)))
	for _, word := range slices.Sorted(maps.Keys(s.counts)) {
		buf = append(buf, protocol.SerializeString(word)...)
		buf = append(buf, protocol.SerializeUint32(s.counts[word])...)
	}
	return buf, nil
}
