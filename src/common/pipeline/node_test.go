package pipeline

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"time"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
)

const (
	client           = uint64(77)
	dataCode         = messages.VocabularyCode
	senderA, senderB = uint16(1), uint16(2)
	self             = uint16(9)
)

type harness struct {
	t      *testing.T
	node   *Node
	out    *middleware.MockMiddleware
	acked  int
	nacked int
}

// noCompaction deja todo en el WAL; compactAlways compacta apenas el WAL alcanza al snapshot.
const (
	noCompaction  = int64(1) << 40
	compactAlways = int64(1)
)

// forwarder reenvía cada dato a "next_0".
func forwarder(out *middleware.MockMiddleware) Config {
	return Config{
		Process: func(msg middleware.Message) ([]Output, error) {
			return []Output{{Target: Target{Exchange: out, Key: "next_0"}, Code: dataCode, Body: msg.Body}}, nil
		},
	}
}

// bytesState concatena los cuerpos recibidos; un cuerpo "bad" se rechaza.
type bytesState struct{ all []byte }

func (s *bytesState) Apply(_ messages.InnerMsgCode, body []byte) error {
	if string(body) == "bad" {
		return errors.New("bad body")
	}
	s.all = append(s.all, body...)
	return nil
}

func (s *bytesState) Snapshot() ([]byte, error) {
	return bytes.Clone(s.all), nil
}

// accumulator retiene los cuerpos en el WAL y los relee al cerrar; stateAccumulator los
// acumula en un State que se compacta en snapshots.
func accumulator(out *middleware.MockMiddleware) Config {
	return Config{
		Retain: true,
		Finish: func(_ uint64, data Replay) ([]Output, error) {
			var all []byte
			err := data(func(_ messages.InnerMsgCode, body []byte) error {
				all = append(all, body...)
				return nil
			})
			slices.Sort(all)
			return []Output{{Target: Target{Exchange: out, Key: "next_0"}, Code: dataCode, Body: all}}, err
		},
	}
}

func stateAccumulator(out *middleware.MockMiddleware) Config {
	return Config{
		NewState: func(uint64) State { return &bytesState{} },
		LoadState: func(_ uint64, snapshot []byte) (State, error) {
			return &bytesState{all: bytes.Clone(snapshot)}, nil
		},
		FinishState: func(_ uint64, state State) ([]Output, error) {
			all := bytes.Clone(state.(*bytesState).all)
			slices.Sort(all)
			return []Output{{Target: Target{Exchange: out, Key: "next_0"}, Code: dataCode, Body: all}}, nil
		},
	}
}

func init() {
	checkLocks = true
}

func start(t *testing.T, dir string, batch int, kind func(*middleware.MockMiddleware) Config) *harness {
	t.Helper()
	return startWith(t, dir, batch, time.Hour, noCompaction, kind)
}

func startWithInterval(t *testing.T, dir string, batch int, interval time.Duration, kind func(*middleware.MockMiddleware) Config) *harness {
	t.Helper()
	return startWith(t, dir, batch, interval, noCompaction, kind)
}

func startCompacting(t *testing.T, dir string, batch int, kind func(*middleware.MockMiddleware) Config) *harness {
	t.Helper()
	return startWith(t, dir, batch, time.Hour, compactAlways, kind)
}

func startWith(t *testing.T, dir string, batch int, interval time.Duration, snapshotMinBytes int64, kind func(*middleware.MockMiddleware) Config) *harness {
	t.Helper()
	out := middleware.NewMockMiddleware()
	config := kind(out)
	config.Self = self
	config.Persistence = nodeconfig.Persistence{
		CommitBatchSize:  batch,
		CommitInterval:   interval,
		StateDir:         dir,
		TombstoneTTL:     time.Hour,
		SnapshotMinBytes: snapshotMinBytes,
	}
	config.Senders = func(uint64) []uint16 { return []uint16{senderA, senderB} }
	config.Accepts = []messages.InnerMsgCode{dataCode}
	config.EOFTargets = func(uint64) []Target { return []Target{{Exchange: out, Key: "next_0"}} }
	config.OnFatal = func(err error) { t.Fatalf("fatal: %v", err) }

	node, err := New(config)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	node.Start()
	return &harness{t: t, node: node, out: out}
}

func (h *harness) send(msg middleware.Message) {
	h.node.Handle(msg, func() { h.acked++ }, func() { h.nacked++ })
}

func (h *harness) data(sender uint16, msgID uint64, body string) {
	h.send(middleware.Message{ClientID: client, MsgCode: dataCode, Sender: sender, MsgID: msgID, Body: []byte(body)})
}

func (h *harness) eof(sender uint16, count uint64) {
	body, _ := (&messages.EofMsg{DataCount: count}).ToBytes()
	h.send(middleware.Message{ClientID: client, MsgCode: messages.EOFCode, Sender: sender, Body: body})
}

func (h *harness) split() (data []middleware.Message, eofCounts []uint64) {
	for _, msg := range h.out.SentMessages {
		if msg.MsgCode == messages.EOFCode {
			eof, err := messages.EofMsgFromBytes(msg.Body)
			if err != nil {
				h.t.Fatal(err)
			}
			eofCounts = append(eofCounts, eof.DataCount)
			continue
		}
		data = append(data, msg)
	}
	return data, eofCounts
}

func (h *harness) expectFinished(dataMessages int, eofCount uint64) {
	h.t.Helper()
	data, eofs := h.split()
	if len(data) != dataMessages || len(eofs) != 1 || eofs[0] != eofCount {
		h.t.Fatalf("expected %d data and one EOF(%d), got %d data and EOFs %v", dataMessages, eofCount, len(data), eofs)
	}
	if clients, _ := h.node.store.Clients(); len(clients) != 0 {
		h.t.Errorf("state not removed: %v", clients)
	}
}

func TestDuplicatedDataAndEOFAreIgnored(t *testing.T) {
	h := start(t, t.TempDir(), 1, forwarder)
	h.data(senderA, 1, "x")
	h.data(senderA, 1, "x")
	h.eof(senderA, 1)
	h.eof(senderA, 1)
	if _, eofs := h.split(); len(eofs) != 0 {
		t.Fatal("closed before the EOF of every sender")
	}
	h.eof(senderB, 0)
	h.expectFinished(1, 1)
	if h.acked != 5 || h.nacked != 0 {
		t.Errorf("acked=%d nacked=%d", h.acked, h.nacked)
	}
}

func TestEOFBeforeDataWaitsForAnnouncedCount(t *testing.T) {
	h := start(t, t.TempDir(), 1, forwarder)
	h.eof(senderA, 2)
	h.eof(senderB, 0)
	h.data(senderA, 1, "x")
	if _, eofs := h.split(); len(eofs) != 0 {
		t.Fatal("closed with a message still missing")
	}
	h.data(senderA, 2, "y")
	h.expectFinished(2, 2)
}

func TestLateMessagesOfFinishedClientAreDiscarded(t *testing.T) {
	dir := t.TempDir()
	h := start(t, dir, 1, forwarder)
	h.eof(senderA, 0)
	h.eof(senderB, 0)
	h.expectFinished(0, 0)
	h.data(senderA, 5, "late")
	h.eof(senderA, 0)

	restarted := start(t, dir, 1, forwarder)
	restarted.data(senderA, 5, "late")
	if len(restarted.out.SentMessages) != 0 || restarted.acked != 1 {
		t.Errorf("late message was processed: sent=%d acked=%d", len(restarted.out.SentMessages), restarted.acked)
	}
	h.expectFinished(0, 0)
}

func TestCrashBeforeFlushReemitsWithSameID(t *testing.T) {
	dir := t.TempDir()
	h := start(t, dir, 10, forwarder)
	h.data(senderA, 1, "x")
	if h.acked != 0 {
		t.Fatal("acked before flushing")
	}

	restarted := start(t, dir, 1, forwarder) // se pierde lo no persistido
	restarted.data(senderA, 1, "x")          // Rabbit reentrega
	first, second := h.out.SentMessages[0], restarted.out.SentMessages[0]
	if first.MsgID != second.MsgID || first.Sender != self {
		t.Errorf("re-emission changed identity: %+v vs %+v", first, second)
	}
	restarted.eof(senderA, 1)
	restarted.eof(senderB, 0)
	restarted.expectFinished(1, 1)
}

func TestRecoveryKeepsSeenAndSentCounts(t *testing.T) {
	dir := t.TempDir()
	h := start(t, dir, 1, forwarder)
	h.data(senderA, 1, "x")
	h.eof(senderB, 0)

	restarted := start(t, dir, 1, forwarder)
	restarted.data(senderA, 1, "x") // reentrega de algo ya persistido
	restarted.data(senderA, 2, "y")
	restarted.eof(senderA, 2)
	// Solo reenvía el mensaje nuevo, pero el EOF anuncia los dos.
	restarted.expectFinished(1, 2)
}

func TestAccumulatorFinishIsDeterministicAcrossRestarts(t *testing.T) {
	results := make([]middleware.Message, 0, 2)
	for _, crash := range []bool{false, true} {
		dir := t.TempDir()
		h := start(t, dir, 1, accumulator)
		h.data(senderA, 1, "c")
		h.data(senderB, 7, "a")
		h.eof(senderA, 1)
		if crash {
			h = start(t, dir, 1, accumulator)
		}
		h.eof(senderB, 1)
		h.expectFinished(1, 1)
		data, _ := h.split()
		results = append(results, data[0])
	}
	if !bytes.Equal(results[0].Body, results[1].Body) || results[0].MsgID != results[1].MsgID {
		t.Errorf("finish not deterministic: %+v vs %+v", results[0], results[1])
	}
	if string(results[0].Body) != "ac" {
		t.Errorf("unexpected accumulated body %q", results[0].Body)
	}
}

func TestStartFinishesClientCompletedBeforeCrash(t *testing.T) {
	dir := t.TempDir()
	h := start(t, dir, 10, accumulator)
	h.data(senderA, 1, "z")
	h.eof(senderA, 1)
	// El último EOF se persiste y el nodo cae antes de emitir el cierre.
	h.node.mu.Lock()
	h.node.committer.Flush()
	h.node.mu.Unlock()
	body := []byte{}
	body = appendEOFEntry(body, senderB)
	if err := h.node.store.Append(client, body); err != nil {
		t.Fatal(err)
	}

	restarted := start(t, dir, 1, accumulator)
	restarted.expectFinished(1, 1)
}

func TestPeriodicFlushAcksWithoutFullBatch(t *testing.T) {
	h := startWithInterval(t, t.TempDir(), 100, 5*time.Millisecond, forwarder)
	defer h.node.Close()

	acked := make(chan struct{})
	msg := middleware.Message{ClientID: client, MsgCode: dataCode, Sender: senderA, MsgID: 1, Body: []byte("x")}
	h.node.Handle(msg, func() { close(acked) }, func() { t.Error("unexpected nack") })

	select {
	case <-acked:
	case <-time.After(2 * time.Second):
		t.Fatal("periodic flush did not happen")
	}
}

func TestCloseFlushesPendingAcks(t *testing.T) {
	h := start(t, t.TempDir(), 100, forwarder)
	h.data(senderA, 1, "x")
	if h.acked != 0 {
		t.Fatalf("acked before flush: %d", h.acked)
	}
	h.node.Close()
	if h.acked != 1 {
		t.Errorf("expected Close to flush and ack, got %d acks", h.acked)
	}
}

func TestLockedFunctionsPanicWithoutLock(t *testing.T) {
	h := start(t, t.TempDir(), 10, forwarder)
	defer func() {
		if recover() == nil {
			t.Error("expected a panic when calling a Locked function without the lock")
		}
	}()
	h.node.finishIfReadyLocked(client)
}
