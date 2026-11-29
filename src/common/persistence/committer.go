package persistence

import (
	"fmt"
)

// Committer implementa el group commit: acumula las entradas de hasta maxPending mensajes,
// las escribe en un registro por cliente y recién entonces ackea. El flush periódico lo
// dispara quien lo usa.
//
// No es seguro para uso concurrente: quien lo usa debe serializar las llamadas junto con
// la actualización de su propio estado.
type Committer struct {
	store      *ClientStore
	maxPending int
	onError    func(error)

	pending map[uint64][]byte
	acks    []func()
}

// NewCommitter crea un committer. onError recibe las fallas de escritura: como el estado en
// memoria ya quedó adelantado al disco, debe terminar el proceso.
func NewCommitter(store *ClientStore, maxPending int, onError func(error)) *Committer {
	return &Committer{
		store:      store,
		maxPending: maxPending,
		onError:    onError,
		pending:    map[uint64][]byte{},
	}
}

// Stage difiere el ack de un mensaje hasta el próximo flush. entry puede ser nil
// (duplicados: no agregan estado).
func (c *Committer) Stage(clientID uint64, entry *Entry, ack func()) {
	if entry != nil {
		c.pending[clientID] = AppendEntry(c.pending[clientID], *entry)
	}
	c.acks = append(c.acks, ack)
	if len(c.acks) >= c.maxPending {
		c.Flush()
	}
}

// Flush persiste lo pendiente y ackea.
func (c *Committer) Flush() {
	for clientID, payload := range c.pending {
		if err := c.store.Append(clientID, payload); err != nil {
			c.onError(fmt.Errorf("flushing state of client %d: %w", clientID, err))
			return
		}
		delete(c.pending, clientID)
	}
	for _, ack := range c.acks {
		ack()
	}
	c.acks = c.acks[:0]
}
