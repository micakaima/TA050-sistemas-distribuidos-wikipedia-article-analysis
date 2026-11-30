package gateway

import (
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	qresult "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	clientregistry "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/gateway/client_registry"
)

type testGateway struct {
	*Gateway
	t       *testing.T
	dir     string
	control *middleware.MockMiddleware
	columns *middleware.MockMiddleware
}

func newTestGateway(t *testing.T, dir string, expectedQueries int) *testGateway {
	t.Helper()
	active, orphans, err := loadActiveClients(dir, false)
	if err != nil {
		t.Fatalf("loadActiveClients: %v", err)
	}
	t.Cleanup(func() { active.Close() })
	control, columns := middleware.NewMockMiddleware(), middleware.NewMockMiddleware()
	gw := &Gateway{
		registry:             clientregistry.NewClientRegistry(),
		columnFilterExchange: columns,
		columnFilterAmount:   2,
		columnFilterPrefix:   "raw_articles",
		controlExchange:      control,
		active:               active,
		orphans:              orphans,
		expectedQueries:      expectedQueries,
	}
	return &testGateway{Gateway: gw, t: t, dir: dir, control: control, columns: columns}
}

// connect registra un cliente como lo hace Run y atiende su conexión en otra goroutine.
func (g *testGateway) connect() (clientregistry.ClientState, net.Conn, chan struct{}) {
	g.t.Helper()
	server, clientConn := net.Pipe()
	client := clientregistry.NewClientState(server, 0)
	if err := g.active.Started(client.ClientID); err != nil {
		g.t.Fatal(err)
	}
	g.registry.Add(client)
	done := make(chan struct{})
	go func() {
		g.handleClientRequest(client)
		close(done)
	}()
	return client, clientConn, done
}

func (g *testGateway) aborted() []uint64 {
	var ids []uint64
	for _, msg := range g.control.SentMessages {
		if msg.MsgCode != messages.AbortCode {
			g.t.Errorf("unexpected control message code %v", msg.MsgCode)
		}
		ids = append(ids, msg.ClientID)
	}
	return ids
}

// openClients relee el log como lo haría el gateway al reiniciar.
func (g *testGateway) openClients() []uint64 {
	g.t.Helper()
	active, pending, err := loadActiveClients(g.dir, false)
	if err != nil {
		g.t.Fatal(err)
	}
	active.Close()
	return pending
}

func wait(t *testing.T, done chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("client handler did not return")
	}
}

func sendEOF(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := external.WriteEOF(conn); err != nil {
		t.Fatal(err)
	}
	if code, err := external.ReadMsgCode(conn); err != nil || code != external.Ack {
		t.Fatalf("expected Ack for EOF, got %v %v", code, err)
	}
}

func TestClientDisconnectedWhileStreamingIsAborted(t *testing.T) {
	g := newTestGateway(t, t.TempDir(), 5)
	client, conn, done := g.connect()
	conn.Close()
	wait(t, done)

	if ids := g.aborted(); !slices.Equal(ids, []uint64{client.ClientID}) {
		t.Errorf("expected one Abort for %d, got %v", client.ClientID, ids)
	}
	if _, ok := g.registry.Get(client.ClientID); ok {
		t.Error("client still registered")
	}
	if open := g.openClients(); len(open) != 0 {
		t.Errorf("client still open in the log: %v", open)
	}
	if len(g.columns.SentMessages) != 0 {
		t.Errorf("no EOF must reach the pipeline, got %d messages", len(g.columns.SentMessages))
	}
}

func TestClientDisconnectedWhileWaitingResultsIsAborted(t *testing.T) {
	g := newTestGateway(t, t.TempDir(), 5)
	client, conn, done := g.connect()
	sendEOF(t, conn)
	conn.Close()
	wait(t, done)

	if ids := g.aborted(); !slices.Equal(ids, []uint64{client.ClientID}) {
		t.Errorf("expected one Abort for %d, got %v", client.ClientID, ids)
	}
	if open := g.openClients(); len(open) != 0 {
		t.Errorf("client still open in the log: %v", open)
	}

	// Un resultado tardío del cliente abortado se ackea y se descarta.
	acked := 0
	body, _ := (&qresult.QueryResult{QueryCode: qresult.Q1Code, ResultPayload: []byte("r")}).ToBytes()
	g.handleClientResponse(middleware.Message{ClientID: client.ClientID, MsgCode: messages.ResultCode, Body: body},
		func() { acked++ }, func() { t.Error("unexpected nack") })
	if acked != 1 {
		t.Errorf("late result not acked")
	}
}

func TestFailedResultWriteIsAckedAndAborts(t *testing.T) {
	g := newTestGateway(t, t.TempDir(), 5)
	server, clientConn := net.Pipe()
	client := clientregistry.NewClientState(server, 0)
	g.active.Started(client.ClientID)
	g.registry.Add(client)
	clientConn.Close()

	acked, nacked := 0, 0
	body, _ := (&qresult.QueryResult{QueryCode: qresult.Q1Code, ResultPayload: []byte("r")}).ToBytes()
	g.handleClientResponse(middleware.Message{ClientID: client.ClientID, MsgCode: messages.ResultCode, Body: body},
		func() { acked++ }, func() { nacked++ })

	if acked != 1 || nacked != 0 {
		t.Errorf("acked=%d nacked=%d: the result must not be requeued", acked, nacked)
	}
	if ids := g.aborted(); !slices.Equal(ids, []uint64{client.ClientID}) {
		t.Errorf("expected one Abort, got %v", ids)
	}
}

func TestFinishedClientIsNotAborted(t *testing.T) {
	g := newTestGateway(t, t.TempDir(), 1)
	client, conn, done := g.connect()
	sendEOF(t, conn)

	go func() {
		body, _ := (&qresult.QueryResult{QueryCode: qresult.Q1Code, ResultPayload: []byte("r")}).ToBytes()
		g.handleClientResponse(middleware.Message{ClientID: client.ClientID, MsgCode: messages.ResultCode, Body: body},
			func() {}, func() { t.Error("unexpected nack") })
	}()
	if code, _ := external.ReadMsgCode(conn); code != external.QueryResult {
		t.Fatalf("expected a QueryResult, got %v", code)
	}
	if _, err := external.ReadQueryResult(conn); err != nil {
		t.Fatal(err)
	}
	if code, _ := external.ReadMsgCode(conn); code != external.EOF {
		t.Fatalf("expected EOF, got %v", code)
	}
	external.WriteAck(conn)
	wait(t, done)
	conn.Close()

	if ids := g.aborted(); len(ids) != 0 {
		t.Errorf("finished client was aborted: %v", ids)
	}
	if open := g.openClients(); len(open) != 0 {
		t.Errorf("client still open in the log: %v", open)
	}
}

func TestRestartedGatewayAbortsClientsLeftOpen(t *testing.T) {
	dir := t.TempDir()
	before := newTestGateway(t, dir, 5)
	for _, id := range []uint64{30, 10, 20} {
		before.active.Started(id)
	}
	before.active.Ended(20)
	// Simula un SIGKILL a mitad de una escritura: cola corrupta.
	f, _ := os.OpenFile(filepath.Join(dir, activeClientsFileName), os.O_APPEND|os.O_WRONLY, 0644)
	f.Write([]byte{0, 0, 0, 9, 1, 2})
	f.Close()

	after := newTestGateway(t, dir, 5)
	after.abortOrphans()
	if ids := after.aborted(); !slices.Equal(ids, []uint64{10, 30}) {
		t.Errorf("expected Aborts for 10 and 30, got %v", ids)
	}
	if open := after.openClients(); len(open) != 0 {
		t.Errorf("orphans still open after the Abort: %v", open)
	}
}
