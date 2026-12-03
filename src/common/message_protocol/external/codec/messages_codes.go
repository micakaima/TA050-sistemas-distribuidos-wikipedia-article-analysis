package messageprotocol

import (
	"io"
	"net"
	"time"

	utils "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/utils"
)

type ExternalMsgCode byte

const (
	Article ExternalMsgCode = iota
	ArticlesBatch
	EOF
	Ack
	QueryResult
	Redirect
	Heartbeat
	Election
	Coordinator
	Hello

	// Coordinacion del rate limit entre los image_downloaders (ver rate_limit.go).
	RLHello
	RLReport
	RLPause
	Unknown
)

// Lee el código del tipo de mensaje recibido.
func ReadMsgCode(reader io.Reader) (ExternalMsgCode, error) {
	msgCodeByte, err := utils.ReadByte(reader)
	if err != nil {
		return Unknown, err
	}
	msgType := ExternalMsgCode(msgCodeByte)
	return msgType, nil
}

// Lee el código del tipo de mensaje recibido a traves de una conexión TCP, con timeout.
func ReadMsgCodeWithDeadline(conn net.Conn, timeout time.Duration) (ExternalMsgCode, error) {
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return Unknown, err
	}
	defer func() {
		_ = conn.SetReadDeadline(time.Time{})
	}()
	return ReadMsgCode(conn)
}
