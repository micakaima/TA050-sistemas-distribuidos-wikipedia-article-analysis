package pipeline

import "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/persistence"

func appendEOFEntry(buf []byte, sender uint16) []byte {
	return persistence.AppendEntry(buf, persistence.Entry{Type: persistence.EOFEntry, Sender: sender})
}
