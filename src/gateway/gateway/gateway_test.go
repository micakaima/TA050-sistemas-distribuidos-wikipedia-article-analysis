package gateway

import (
	"io"
	"net"
	"testing"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	qresult "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	clientregistry "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/gateway/client_registry"
)

func TestRepeatedQueryResultIsDeliveredOnce(t *testing.T) {
	server, clientConn := net.Pipe()
	gw := &Gateway{registry: clientregistry.NewClientRegistry(), expectedQueries: 2}
	client := clientregistry.NewClientState(server, 0)
	gw.registry.Add(client)

	received := make(chan []external.ExternalMsgCode, 1)
	go func() {
		var codes []external.ExternalMsgCode
		for {
			code, err := external.ReadMsgCode(clientConn)
			if err != nil {
				break
			}
			codes = append(codes, code)
			if code == external.EOF {
				external.WriteAck(clientConn)
				break
			}
			if _, err := external.ReadQueryResult(clientConn); err != nil {
				break
			}
		}
		io.Copy(io.Discard, clientConn)
		received <- codes
	}()

	acked := 0
	send := func(query qresult.QueryResultCode) {
		body, _ := (&qresult.QueryResult{QueryCode: query, ResultPayload: []byte("r")}).ToBytes()
		gw.handleClientResponse(middleware.Message{ClientID: client.ClientID, MsgCode: messages.ResultCode, Body: body},
			func() { acked++ }, func() { t.Error("unexpected nack") })
	}
	send(qresult.Q1Code)
	send(qresult.Q1Code)
	send(qresult.Q2Code)
	send(qresult.Q2Code)
	server.Close()

	codes := <-received
	if len(codes) != 3 || codes[2] != external.EOF {
		t.Errorf("expected two results and one EOF, got %v", codes)
	}
	if acked != 4 {
		t.Errorf("expected every message acked, got %d", acked)
	}
	if _, ok := gw.registry.Get(client.ClientID); ok {
		t.Error("client not removed after the last query")
	}
}
