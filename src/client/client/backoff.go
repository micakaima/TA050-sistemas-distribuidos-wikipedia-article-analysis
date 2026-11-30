package client

import (
	"math/rand/v2"
	"time"
)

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
