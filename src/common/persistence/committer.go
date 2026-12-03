package persistence

import (
	"fmt"
)

// Committer implementa el group commit: escribe lo acumulado y recién entonces ackea.
// No es seguro para uso concurrente.
type Committer struct {
	store      *ClientStore
	maxPending int
	onError    func(error)

	pending map[uint64][]byte
	acks    []func()
}

// onError recibe las fallas de escritura: como el estado en
// memoria ya quedó adelantado al disco, debe terminar el proceso.
func NewCommitter(store *ClientStore, maxPending int, onError func(error)) *Committer {
	return &Committer{
		store:      store,
		maxPending: maxPending,
		onError:    onError,
		pending:    map[uint64][]byte{},
	}
}

func (c *Committer) Stage(clientID uint64, entry *Entry, ack func()) {
	if entry != nil {
		c.pending[clientID] = AppendEntry(c.pending[clientID], *entry)
	}
	c.acks = append(c.acks, ack)
	if len(c.acks) >= c.maxPending {
		c.Flush()
	}
}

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
