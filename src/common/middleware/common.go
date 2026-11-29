package middleware

import (
	"fmt"
	"sync"
	"time"

	inner "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"

	amqp "github.com/rabbitmq/amqp091-go"
)

const defaultPrefetchCount = 1
const prefetchSize = 0

type commonMiddleware struct {
	connection  *amqp.Connection
	channel     *amqp.Channel
	consumerTag string
	prefetch    int
	sendMu      sync.Mutex
	// ackMu serializa ack/nack, que pueden llamarse desde otra goroutine que la del consumo.
	ackMu sync.Mutex
}

func (m *commonMiddleware) consume(queueName string, callbackFunc func(msg Message, ack func(), nack func())) error {
	prefetch := m.prefetch
	if prefetch <= 0 {
		prefetch = defaultPrefetchCount
	}
	if err := m.channel.Qos(prefetch, prefetchSize, false); err != nil {
		return fmt.Errorf("%w: %w", ErrMessageMiddlewareMessage, err)
	}

	m.consumerTag = fmt.Sprintf("consumer_%s_%d", queueName, time.Now().UnixNano())

	messages, err := m.channel.Consume(
		queueName,
		m.consumerTag,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMessageMiddlewareMessage, err)
	}

	for delivery := range messages {
		var clientID uint64
		var msgCode inner.InnerMsgCode
		if delivery.Headers != nil {
			if val, ok := delivery.Headers[ClientIDHeader].(int64); ok {
				clientID = uint64(val)
			}
			if val, ok := delivery.Headers[MsgCodeHeader].(byte); ok {
				msgCode = inner.InnerMsgCode(val)
			}
		}
		msg := Message{
			ClientID: clientID,
			MsgCode:  msgCode,
			Body:     delivery.Body,
		}
		deliveryTag := delivery.DeliveryTag
		ack := func() {
			m.ackMu.Lock()
			defer m.ackMu.Unlock()
			_ = m.channel.Ack(deliveryTag, false)
		}
		nack := func() {
			m.ackMu.Lock()
			defer m.ackMu.Unlock()
			_ = m.channel.Nack(deliveryTag, false, true)
		}
		callbackFunc(msg, ack, nack)
	}

	return nil
}

func (m *commonMiddleware) StopConsuming() error {
	if m.consumerTag != "" && m.channel != nil {
		if err := m.channel.Cancel(m.consumerTag, false); err != nil {
			return ErrMessageMiddlewareDisconnected
		}
	}
	return nil
}

func (m *commonMiddleware) Close() error {
	m.sendMu.Lock()
	defer m.sendMu.Unlock()

	if m.channel != nil {
		_ = m.channel.Close()
	}

	if m.connection != nil {
		if err := m.connection.Close(); err != nil {
			return ErrMessageMiddlewareClose
		}
	}

	return nil
}

func (m *commonMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	return nil
}

func (m *commonMiddleware) Send(msg Message) error {
	return nil
}
