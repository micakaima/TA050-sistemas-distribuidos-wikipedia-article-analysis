package client

import (
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	external "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/external/codec"
	qresult "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/querys_results"
	article "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/raw_article"
	errors "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"

	"github.com/parquet-go/parquet-go"
)

type ClientConfig struct {
	LoadBalancerHost          string
	LoadBalancerPort          string
	InputDir                  string
	OutputDir                 string
	BatchSize                 uint32
	ConnectionAttempts        int
	ConnectionAttemptsDelayMs int
	SessionAttempts           int
	MaxRetryDelayMs           int
}

type Client struct {
	connMu   sync.Mutex
	conn     net.Conn
	running  atomic.Bool
	stopCh   chan struct{}
	stopOnce sync.Once
	config   ClientConfig
}

func NewClient(config ClientConfig) (*Client, error) {
	client := &Client{config: config, stopCh: make(chan struct{})}
	client.running.Store(true)
	return client, nil
}

func (client *Client) stop() {
	client.stopOnce.Do(func() {
		client.running.Store(false)
		close(client.stopCh)
		client.closeConn()
	})
}

func (client *Client) wait(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-client.stopCh:
		return false
	}
}

func (client *Client) retryDelay(retry int) time.Duration {
	base := time.Duration(client.config.ConnectionAttemptsDelayMs) * time.Millisecond
	maxDelay := time.Duration(client.config.MaxRetryDelayMs) * time.Millisecond
	return backoffDelay(base, maxDelay, retry)
}

func (client *Client) obtainGateway() (string, string, error) {
	config := client.config
	loadBalancerConn, err := client.connectTo(config.LoadBalancerHost, config.LoadBalancerPort)
	if err != nil {
		return "", "", err
	}
	defer loadBalancerConn.Close()
	if err := expectMsgType(loadBalancerConn, external.Redirect); err != nil {
		return "", "", err
	}
	serverHost, serverPort, err := external.ReadRedirect(loadBalancerConn)
	if err != nil {
		return "", "", err
	}
	serverPortStr := strconv.Itoa(serverPort)
	return serverHost, serverPortStr, nil
}

func (client *Client) connectTo(host, port string) (net.Conn, error) {
	attempts := max(client.config.ConnectionAttempts, 1)
	var err error
	for attempt := 1; attempt <= attempts; attempt++ {
		var conn net.Conn
		if conn, err = net.Dial("tcp", host+":"+port); err == nil {
			return conn, nil
		}
		if attempt == attempts {
			break
		}
		delay := client.retryDelay(attempt)
		slog.Warn(fmt.Sprintf("Retrying connection to %s...", host), "attempt", attempt, "delay", delay)
		if !client.wait(delay) {
			break
		}
	}
	return nil, err
}

func expectMsgType(conn net.Conn, expectedMsgCode external.ExternalMsgCode) error {
	msgCode, err := external.ReadMsgCode(conn)
	if err != nil {
		slog.Error("While reading message type", "err", err)
		return err
	}
	if msgCode != expectedMsgCode {
		return fmt.Errorf(UnexpectedMsgError)
	}
	return nil
}

// Run ejecuta la sesión y, si se corta (p. ej. cayó el gateway), la reinicia desde cero: el
// servidor aborta al cliente anterior y la nueva sesión es un cliente nuevo.
func (client *Client) Run() error {
	done := make(chan struct{})
	client.handleSignals(done)
	defer close(done)

	attempts := max(client.config.SessionAttempts, 1)
	var err error
	for attempt := 1; attempt <= attempts; attempt++ {
		err = client.runSession()
		if err == nil || !client.running.Load() {
			return nil
		}
		slog.Warn("[CLIENT] Session lost", "attempt", attempt, "max_attempts", attempts, "err", err)
		if attempt < attempts {
			delay := client.retryDelay(attempt)
			slog.Info("[CLIENT] Waiting before restarting the session", "delay", delay)
			if !client.wait(delay) {
				return nil
			}
			slog.Info("[CLIENT] Restarting from scratch as a new client")
		}
	}
	return err
}

func (client *Client) runSession() error {
	serverHost, serverPort, err := client.obtainGateway()
	if err != nil {
		slog.Debug("While obtaining gateway", "err", err)
		return err
	}
	conn, err := client.connectTo(serverHost, serverPort)
	if err != nil {
		slog.Debug(fmt.Sprintf("While connecting to %s: %s", serverHost, err.Error()))
		return err
	}
	if !client.setConn(conn) {
		return nil
	}
	defer client.closeConn()
	slog.Info("[CLIENT] Connected to gateway", "gateway", serverHost)

	start := time.Now()
	if err := client.sendWikiRecords(); err != nil {
		return err
	}
	if err := client.recvQueriesAnswers(); err != nil {
		return err
	}
	slog.Info(fmt.Sprintf("[CLIENT] Total Time Elapsed: %v", time.Since(start)))
	return nil
}

func (client *Client) setConn(conn net.Conn) bool {
	client.connMu.Lock()
	defer client.connMu.Unlock()
	if !client.running.Load() {
		conn.Close()
		return false
	}
	client.conn = conn
	return true
}

func (client *Client) closeConn() {
	client.connMu.Lock()
	defer client.connMu.Unlock()
	if client.conn != nil {
		client.conn.Close()
	}
}

func (client *Client) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("SIGTERM signal received")
			client.stop()
		case <-done:
			return
		}
	}()
}

func (client *Client) sendWikiRecords() error {
	files, err := os.ReadDir(client.config.InputDir)
	if err != nil {
		slog.Error("While reading input dir", "err", err)
		return err
	}
	for _, file := range files {
		filepath := filepath.Join(client.config.InputDir, file.Name())
		if err := client.sendFileRows(filepath); err != nil {
			slog.Error("While sending file rows", "err", err)
			return err
		}
	}
	if err := client.sendEOF(); err != nil {
		slog.Error("While sending EOF", "err", err)
		return err
	}
	return nil
}

func (client *Client) sendFileRows(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := parquet.NewReader(file)
	defer reader.Close()

	batch := article.NewEmptyArticlesBatch(int(client.config.BatchSize))
	for {
		rawArticle := make(article.RawArticle)
		if err := reader.Read(&rawArticle); err != nil {
			if err == io.EOF {
				return client.flushArticlesBatch(batch)
			}
			return err
		}
		batch.Add(&rawArticle)

		if batch.Len() >= int(client.config.BatchSize) {
			if err := client.flushArticlesBatch(batch); err != nil {
				return err
			}
			batch = article.NewEmptyArticlesBatch(int(client.config.BatchSize))
		}

	}
}

func (client *Client) flushArticlesBatch(batch article.RawArticlesBatch) error {
	if batch.Len() > 0 {
		if err := external.WriteArticlesBatch(client.conn, batch); err != nil {
			return err
		}
		if err := expectMsgType(client.conn, external.Ack); err != nil {
			return err
		}
	}
	return nil
}

func (client *Client) sendEOF() error {
	if err := external.WriteEOF(client.conn); err != nil {
		return err
	}
	if err := expectMsgType(client.conn, external.Ack); err != nil {
		return err
	}
	return nil
}

func (client *Client) recvQueriesAnswers() error {
	for {
		msgCode, err := external.ReadMsgCode(client.conn)
		if err != nil {
			slog.Error("While reading message code")
			return err
		}

		switch msgCode {
		case external.QueryResult:
			if err := client.handleQueryResult(); err != nil {
				slog.Error("While handling Query Result message", "err", err)
				return err
			}
		case external.EOF:
			if err := client.handleEOF(); err != nil {
				slog.Error("While handling EOF message", "err", err)
				return err
			}
			return nil
		default:
			return fmt.Errorf(errors.UnknownExtMsgCode)
		}
	}
}

func (client *Client) handleQueryResult() error {
	queryResult, err := external.ReadQueryResult(client.conn)
	if err != nil {
		slog.Debug("While reading Query Result message")
		return err
	}
	if err := client.saveResult(queryResult); err != nil {
		slog.Debug("While saving query result")
		return err
	}
	return nil
}

func (client *Client) saveResult(queryResult qresult.QueryResult) error {
	path := client.generateOutputPath(queryResult)

	var resultWriter qresult.WritableResult
	switch queryResult.QueryCode {
	case qresult.Q1Code:
		q1Result, err := qresult.Q1ResultFromBytes(queryResult.ResultPayload)
		if err != nil {
			return err
		}
		resultWriter = q1Result

	case qresult.Q2Code:
		q2Result, err := qresult.Q2ResultFromBytes(queryResult.ResultPayload)
		if err != nil {
			return err
		}
		resultWriter = q2Result

	case qresult.Q3Code:
		q3Result, err := qresult.Q3ResultFromBytes(queryResult.ResultPayload)
		if err != nil {
			return err
		}
		resultWriter = q3Result

	case qresult.Q4Code:
		q4Result, err := qresult.Q4ResultFromBytes(queryResult.ResultPayload)
		if err != nil {
			return err
		}
		resultWriter = q4Result

	case qresult.Q5Code:
		q5Result, err := qresult.Q5ResultFromBytes(queryResult.ResultPayload)
		if err != nil {
			return err
		}
		resultWriter = q5Result

	default:
		return fmt.Errorf(errors.UnknownQueryResultCode)
	}
	err := resultWriter.WriteToFile(path)
	if err == nil {
		slog.Info("[CLIENT] Query result saved successfully", "query", queryResult.QueryCode, "file", path)
	}
	return err
}

func (client *Client) handleEOF() error {
	slog.Info("[CLIENT] All query results received and completed successfully")
	if err := external.WriteAck(client.conn); err != nil {
		slog.Debug("While writing Ack message", "err", err)
		return err
	}
	return nil
}

// backoffDelay devuelve la espera antes del reintento número retry (desde 1): base·2^(retry-1)
// acotado a maxDelay, con jitter en la mitad superior ([d/2, d]) para que los clientes de un
// gateway caído no se reconecten todos a la vez.
func backoffDelay(base, maxDelay time.Duration, retry int) time.Duration {
	if base <= 0 {
		return 0
	}
	maxDelay = max(maxDelay, base)
	d := base
	for i := 1; i < retry && d < maxDelay; i++ {
		d *= 2
	}
	d = min(d, maxDelay)
	half := d / 2
	return half + rand.N(d-half+1)
}

func (client *Client) generateOutputPath(queryResult qresult.QueryResult) string {
	return filepath.Join(client.config.OutputDir, fmt.Sprintf("query_%v_result.txt", queryResult.QueryCode))
}
