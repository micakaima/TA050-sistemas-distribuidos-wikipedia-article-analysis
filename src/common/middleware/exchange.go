package middleware

import (
	"fmt"
)

type exchangeMiddleware struct {
	commonMiddleware
	exchange string
	keys     []string
}

func (m *exchangeMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	queueName := ""
	autoDelete := true
	exclusive := true
	if len(m.keys) == 1 {
		queueName = m.keys[0]
		autoDelete = false
		exclusive = false
	}

	queue, err := m.channel.QueueDeclare(
		queueName,
		false, // durable
		autoDelete,
		exclusive,
		false, // noWait
		nil,
	)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMessageMiddlewareMessage, err)
	}

	for _, key := range m.keys {
		err = m.channel.QueueBind(
			queue.Name,
			key,
			m.exchange,
			false,
			nil,
		)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrMessageMiddlewareMessage, err)
		}
	}

	return m.consume(queue.Name, callbackFunc)
}

func (m *exchangeMiddleware) Send(msg Message) error {
	for _, key := range m.keys {
		if err := m.publish(m.exchange, key, msg); err != nil {
			return err
		}
	}
	return nil
}

func (m *exchangeMiddleware) SendToKey(msg Message, routingKey string) error {
	return m.publish(m.exchange, routingKey, msg)
}
