package middleware

type queueMiddleware struct {
	commonMiddleware
	queueName string
}

func (m *queueMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	return m.consume(m.queueName, callbackFunc)
}

func (m *queueMiddleware) Send(msg Message) error {
	// Default exchange: la routing key apunta directo a la cola de esta instancia.
	return m.publish("", m.queueName, msg)
}
