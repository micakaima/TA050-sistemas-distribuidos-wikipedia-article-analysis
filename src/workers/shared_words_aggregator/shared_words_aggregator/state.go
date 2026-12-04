package sharedwordsaggregator

import (
	"maps"
	"slices"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

const inEnglish, inFrench = 1, 2

type languagesState struct {
	languages map[string]uint8
}

func newLanguagesState(uint64) pipeline.State {
	return &languagesState{languages: map[string]uint8{}}
}

func loadLanguagesState(_ uint64, snapshot []byte) (pipeline.State, error) {
	offset := 0
	words, err := protocol.ReadUint32FromBytes(snapshot, &offset)
	if err != nil {
		return nil, err
	}
	state := &languagesState{languages: make(map[string]uint8, words)}
	for range words {
		word, err := protocol.ReadStringFromBytes(snapshot, &offset)
		if err != nil {
			return nil, err
		}
		if state.languages[word], err = protocol.ReadByteFromBytes(snapshot, &offset); err != nil {
			return nil, err
		}
	}
	return state, nil
}

func (s *languagesState) Apply(_ messages.InnerMsgCode, body []byte) error {
	candidates, err := messages.SharedWordCandidateBatchFromBytes(body)
	if err != nil {
		return err
	}
	for _, candidate := range candidates.Items {
		switch candidate.InLanguage {
		case "en":
			s.languages[candidate.Word] |= inEnglish
		case "fr":
			s.languages[candidate.Word] |= inFrench
		}
	}
	return nil
}

func (s *languagesState) Snapshot() ([]byte, error) {
	buf := protocol.SerializeUint32(uint32(len(s.languages)))
	for _, word := range slices.Sorted(maps.Keys(s.languages)) {
		buf = append(buf, protocol.SerializeString(word)...)
		buf = append(buf, s.languages[word])
	}
	return buf, nil
}

func (s *languagesState) sharedWords() []string {
	var words []string
	for word, seen := range s.languages {
		if seen == inEnglish|inFrench {
			words = append(words, word)
		}
	}
	slices.Sort(words)
	return words
}
