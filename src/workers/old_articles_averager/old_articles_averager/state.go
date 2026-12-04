package oldarticlesaverager

import (
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	protocol "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

type averageState struct {
	totalWords uint64
	totalCount uint64
}

func newAverageState(uint64) pipeline.State {
	return &averageState{}
}

func loadAverageState(_ uint64, snapshot []byte) (pipeline.State, error) {
	offset := 0
	totalWords, err := protocol.ReadUint64FromBytes(snapshot, &offset)
	if err != nil {
		return nil, err
	}
	totalCount, err := protocol.ReadUint64FromBytes(snapshot, &offset)
	if err != nil {
		return nil, err
	}
	return &averageState{totalWords: totalWords, totalCount: totalCount}, nil
}

func (s *averageState) Apply(_ messages.InnerMsgCode, body []byte) error {
	wordCounts, err := messages.OldArticleWordCountBatchFromBytes(body)
	if err != nil {
		return err
	}
	for _, wc := range wordCounts.Items {
		s.totalWords += uint64(wc.WordCount)
		s.totalCount++
	}
	return nil
}

func (s *averageState) Snapshot() ([]byte, error) {
	return append(protocol.SerializeUint64(s.totalWords), protocol.SerializeUint64(s.totalCount)...), nil
}

func (s *averageState) average() float64 {
	if s.totalCount == 0 {
		return 0
	}
	return float64(s.totalWords) / float64(s.totalCount)
}
