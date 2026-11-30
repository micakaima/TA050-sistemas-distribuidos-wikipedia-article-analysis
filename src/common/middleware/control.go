package middleware

import (
	"fmt"
)

// ControlExchange es el exchange fanout por el que el gateway avisa a todos los nodos que
// un cliente se abortó. Cada réplica tiene su propia cola nombrada: un nodo caído encuentra
// los avisos pendientes al volver.
const ControlExchange = "control"

type controlMiddleware struct {
	commonMiddleware
	queueName string
}

// ControlQueueName arma el nombre de la cola de control de una réplica.
func ControlQueueName(replicaName string) string {
	return ControlExchange + "." + replicaName
}

// CreateControlMiddleware declara el exchange de control. Con queueName vacío solo publica;
// si no, declara y bindea la cola de la réplica en el momento, para no perder avisos
// publicados antes de empezar a consumir.
func CreateControlMiddleware(queueName string, settings ConnSettings) (Middleware, error) {
	connection, channel, err := connect(settings)
	if err != nil {
		return nil, err
	}
	fail := func() (Middleware, error) {
		_ = channel.Close()
		_ = connection.Close()
		return nil, ErrMessageMiddlewareDisconnected
	}

	if err := channel.ExchangeDeclare(ControlExchange, "fanout", false, false, false, false, nil); err != nil {
		return fail()
	}
	if queueName != "" {
		if _, err := channel.QueueDeclare(queueName, false, false, false, false, nil); err != nil {
			return fail()
		}
		if err := channel.QueueBind(queueName, "", ControlExchange, false, nil); err != nil {
			return fail()
		}
	}

	return &controlMiddleware{
		commonMiddleware: commonMiddleware{connection: connection, channel: channel, prefetch: settings.Prefetch},
		queueName:        queueName,
	}, nil
}

func (m *controlMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	if m.queueName == "" {
		return fmt.Errorf("%w: control middleware without queue", ErrMessageMiddlewareMessage)
	}
	return m.consume(m.queueName, callbackFunc)
}

// Send publica el aviso a todas las colas de control.
func (m *controlMiddleware) Send(msg Message) error {
	return m.publish(ControlExchange, "", msg)
}
