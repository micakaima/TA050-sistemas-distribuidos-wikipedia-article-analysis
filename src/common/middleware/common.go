package middleware

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	inner "TA050-sistemas-distribuidos-wikipedia-article-analysis/src/common/message_protocol/inner/messages"

	amqp "github.com/rabbitmq/amqp091-go"
)

const defaultPrefetchCount = 1
const prefetchSize = 0
const publishTimeout = 30 * time.Second

type commonMiddleware struct {
	connection    *amqp.Connection
	channel       *amqp.Channel
	consumerTag   string
	prefetch      int
	duplicateProb float64
	sendMu        sync.Mutex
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
		if val, ok := delivery.Headers[SenderHeader].(int32); ok {
			msg.Sender = uint16(val)
		}
		if val, ok := delivery.Headers[MsgIDHeader].(int64); ok {
			msg.MsgID = uint64(val)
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

// publish envía msg y espera la confirmación del broker. Sin ella, una publicación que sigue
// en buffers al morir el contenedor puede perderse aunque el input ya haya sido ackeado.
func (m *commonMiddleware) publish(exchange, routingKey string, msg Message) error {
	if err := m.publishOnce(exchange, routingKey, msg); err != nil {
		return err
	}
	// Escenario de demo "duplicación de mensajes": misma identidad, mismo contenido.
	if m.duplicateProb > 0 && rand.Float64() < m.duplicateProb {
		slog.Debug("ME dup", "client", msg.ClientID, "sender", msg.Sender, "msg_id", msg.MsgID)
		return m.publishOnce(exchange, routingKey, msg)
	}
	return nil
}

func (m *commonMiddleware) publishOnce(exchange, routingKey string, msg Message) error {
	m.sendMu.Lock()
	defer m.sendMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()

	confirmation, err := m.channel.PublishWithDeferredConfirmWithContext(
		ctx,
		exchange,
		routingKey,
		false, // mandatory
		false, // immediate
		amqp.Publishing{
			Headers: amqp.Table{
				ClientIDHeader: int64(msg.ClientID),
				MsgCodeHeader:  byte(msg.MsgCode),
				SenderHeader:   int32(msg.Sender),
				MsgIDHeader:    int64(msg.MsgID),
			},
			ContentType: "text/plain",
			Body:        msg.Body,
		})
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMessageMiddlewareMessage, err)
	}
	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMessageMiddlewareMessage, err)
	}
	if !acked {
		return fmt.Errorf("%w: publish not confirmed by the broker", ErrMessageMiddlewareMessage)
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
