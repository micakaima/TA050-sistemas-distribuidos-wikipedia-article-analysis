package pipeline

import (
	"os"
	"testing"

	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
)

func (h *harness) abort() {
	h.node.HandleControl(middleware.Message{ClientID: client, MsgCode: messages.AbortCode},
		func() { h.acked++ }, func() { h.nacked++ })
}

func (h *harness) expectNoState() {
	h.t.Helper()
	if clients, _ := h.node.store.Clients(); len(clients) != 0 {
		h.t.Errorf("state left on disk: %v", clients)
	}
	if len(h.node.clients) != 0 {
		h.t.Errorf("state left in memory: %v", h.node.clients)
	}
}

func TestAbortRemovesStateAndDiscardsLateMessages(t *testing.T) {
	h := start(t, t.TempDir(), 1, accumulator)
	h.data(senderA, 1, "x")
	h.eof(senderA, 1)
	if clients, _ := h.node.store.Clients(); len(clients) != 1 {
		t.Fatalf("expected persisted state before abort, got %v", clients)
	}

	h.abort()
	h.expectNoState()

	h.data(senderB, 1, "late")
	h.eof(senderB, 1)
	h.expectNoState()
	if len(h.out.SentMessages) != 0 {
		t.Errorf("aborted client emitted %d messages", len(h.out.SentMessages))
	}
	if h.acked != 5 || h.nacked != 0 {
		t.Errorf("acked=%d nacked=%d", h.acked, h.nacked)
	}
}

func TestAbortFlushesPendingAcksBeforeDeleting(t *testing.T) {
	h := start(t, t.TempDir(), 10, accumulator)
	h.data(senderA, 1, "x")
	if h.acked != 0 {
		t.Fatal("acked before flushing")
	}
	h.abort()
	if h.acked != 2 {
		t.Errorf("expected the pending data and the abort acked, got %d", h.acked)
	}
	h.expectNoState()
	// Un flush posterior no debe recrear el directorio del cliente.
	h.node.mu.Lock()
	h.node.committer.Flush()
	h.node.mu.Unlock()
	h.expectNoState()
}

func TestAbortSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	h := start(t, dir, 1, forwarder)
	h.data(senderA, 1, "x")
	h.abort()

	restarted := start(t, dir, 1, forwarder)
	restarted.expectNoState()
	restarted.data(senderA, 2, "late")
	restarted.eof(senderA, 2)
	restarted.eof(senderB, 0)
	if len(restarted.out.SentMessages) != 0 {
		t.Errorf("aborted client processed after restart: %d messages", len(restarted.out.SentMessages))
	}
	restarted.expectNoState()
}

func TestRepeatedAbortAndAbortAfterFinishAreNoops(t *testing.T) {
	dir := t.TempDir()
	h := start(t, dir, 1, forwarder)
	h.data(senderA, 1, "x")
	h.eof(senderA, 1)
	h.eof(senderB, 0)
	h.expectFinished(1, 1)
	sent := len(h.out.SentMessages)

	h.abort()
	h.abort()
	if len(h.out.SentMessages) != sent || h.acked != 5 || h.nacked != 0 {
		t.Errorf("sent=%d acked=%d nacked=%d", len(h.out.SentMessages), h.acked, h.nacked)
	}
	h.expectNoState()
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("expected only the tombstones file, got %v", entries)
	}
}

func TestUnknownControlMessageIsAcked(t *testing.T) {
	h := start(t, t.TempDir(), 1, forwarder)
	h.node.HandleControl(middleware.Message{ClientID: client, MsgCode: messages.EOFCode},
		func() { h.acked++ }, func() { h.nacked++ })
	if h.acked != 1 || h.nacked != 0 {
		t.Errorf("acked=%d nacked=%d", h.acked, h.nacked)
	}
}
