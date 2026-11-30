package image_downloader

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/pipeline"

	nodeconfig "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/config"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/logic"
	messages "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/middleware"
	"TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/utils"
	hc "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/health_checker/health_checker"
)

type Config struct {
	Id                    int
	MomHost               string
	MomPort               int
	ImageDownloaderPrefix string
	Q2AggregatorPrefix    string
	Q2AggregatorAmount    int
	BioFilterAmount       int
	MaxDownloadRetries    int
	ClientTimeout         int
	UserAgent             string
	TimeLimit             int
	StorageDir            string
	HeartbeatPort         string
	ShowHeartbeatLogs     bool
	Persistence           nodeconfig.Persistence
}

type ImageDownloaderWorker struct {
	node               *pipeline.Node
	inputExchange      middleware.Middleware
	outputExchange     middleware.ExchangeMiddleware
	downloader         *logic.Downloader
	maxDownloadRetries int
	clientTimeout      int
	userAgent          string
	q2AggregatorPrefix string
	q2AggregatorAmount int
	heartbeatResponder *hc.HeartbeatResponder
}

func New(config Config) (*ImageDownloaderWorker, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort, Prefetch: config.Persistence.Prefetch, DuplicateProb: config.Persistence.DuplicateSendProb}

	inputExchangeRoutingKey := []string{utils.GenerateRoutingKey(config.ImageDownloaderPrefix, config.Id)}
	inputExchange, err := middleware.CreateExchangeMiddleware(config.ImageDownloaderPrefix, inputExchangeRoutingKey, connSettings)
	if err != nil {
		return nil, err
	}
	outputExchange, err := middleware.CreateExchangeMiddleware(config.Q2AggregatorPrefix, []string{}, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, err
	}

	heartbeatResponder, err := hc.NewHeartbeatResponder(getNodeName(config.Id), config.HeartbeatPort, config.ShowHeartbeatLogs, func() {})
	if err != nil {
		inputExchange.Close()
		outputExchange.Close()
		return nil, err
	}

	downloader, err := logic.NewDownloader(logic.DownloaderConfig{
		MaxRetries:    config.MaxDownloadRetries,
		ClientTimeout: config.ClientTimeout,
		UserAgent:     config.UserAgent,
		TimeLimit:     config.TimeLimit,
		StorageDir:    config.StorageDir,
	})
	if err != nil {
		inputExchange.Close()
		outputExchange.Close()
		heartbeatResponder.Stop()
		return nil, err
	}

	worker := &ImageDownloaderWorker{
		inputExchange:      inputExchange,
		outputExchange:     outputExchange,
		downloader:         downloader,
		maxDownloadRetries: config.MaxDownloadRetries,
		clientTimeout:      config.ClientTimeout,
		userAgent:          config.UserAgent,
		q2AggregatorPrefix: config.Q2AggregatorPrefix,
		q2AggregatorAmount: config.Q2AggregatorAmount,
		heartbeatResponder: heartbeatResponder,
	}
	worker.node, err = pipeline.New(pipeline.Config{
		Self:        utils.NodeKey(utils.ImageDownloaderStage, config.Id),
		Control:     &pipeline.ControlConfig{Name: inputExchangeRoutingKey[0], Settings: connSettings},
		Persistence: config.Persistence,
		Senders:     func(uint64) []uint16 { return utils.NodeKeys(utils.BioFilterStage, config.BioFilterAmount) },
		Accepts:     []messages.InnerMsgCode{messages.ImageCandidateCode},
		Process:     worker.process,
		EOFTargets:  worker.eofTargets,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

func (w *ImageDownloaderWorker) Run() {
	done := make(chan struct{})
	w.handleSignals(done)
	defer close(done)
	var wg sync.WaitGroup

	w.heartbeatResponder.Start()
	w.node.Start()

	utils.SpawnWithWG(&wg, func() {
		w.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			w.handleMessage(msg, ack, nack)
		})
	})
	wg.Wait()
	w.shutdown()
}

func (w *ImageDownloaderWorker) handleSignals(done chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case <-signals:
			slog.Info("Graceful shutdown started...")
			w.inputExchange.StopConsuming()
		case <-done:
			return
		}
	}()
}

func (w *ImageDownloaderWorker) shutdown() {
	w.heartbeatResponder.Stop()
	// Antes de cerrar las conexiones: persiste y ackea lo pendiente.
	w.node.Close()
	if err := w.inputExchange.Close(); err != nil {
		slog.Error("While closing input exchange", "err", err)
	}
	if err := w.outputExchange.Close(); err != nil {
		slog.Error("While closing output exchange", "err", err)
	}
}

func (w *ImageDownloaderWorker) handleMessage(msg middleware.Message, ack, nack func()) {
	w.node.Handle(msg, ack, nack)
}

func (w *ImageDownloaderWorker) process(msg middleware.Message) ([]pipeline.Output, error) {
	batch, err := messages.ImageCandidateBatchFromBytes([]byte(msg.Body))
	if err != nil {
		return nil, err
	}
	result := w.downloader.DownloadBatch(*batch)
	target := w.q2Target(msg.ClientID)
	out, err := pipeline.NewOutput(target.Exchange, target.Key, messages.Q2ResultCode, &result)
	if err != nil {
		return nil, err
	}
	return []pipeline.Output{out}, nil
}

func (w *ImageDownloaderWorker) q2Target(clientID uint64) pipeline.Target {
	targetNode := utils.GetTargetNodeByClientID(clientID, w.q2AggregatorAmount)
	return pipeline.Target{Exchange: w.outputExchange, Key: utils.GenerateRoutingKey(w.q2AggregatorPrefix, targetNode)}
}

func (w *ImageDownloaderWorker) eofTargets(clientID uint64) []pipeline.Target {
	return []pipeline.Target{w.q2Target(clientID)}
}

func getNodeName(id int) string {
	return fmt.Sprintf("image_downloader_%d", id)
}
