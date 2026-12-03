package utils

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"sync"
)

const FIXED_SEED = "42"
const GATEWAY_BITS = 16
const CLIENT_BITS = 64 - GATEWAY_BITS // 48 bits

func SpawnWithWG(wg *sync.WaitGroup, fn func()) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		fn()
	}()
}

func WithLock(lock *sync.Mutex, fn func()) {
	lock.Lock()
	defer lock.Unlock()
	fn()
}

func WithLockAndReturn[T any](lock *sync.Mutex, fn func() T) T {
	lock.Lock()
	defer lock.Unlock()
	return fn()
}

func IsTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func IsBrokenConn(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	return false
}

func GenerateRoutingKey(prefix string, id int) string {
	return fmt.Sprintf("%s_%d", prefix, id)
}

func GetTargetNodeByClientID(clientId uint64, amountNodes int) int {
	h := fnv.New64a()
	h.Write([]byte(FIXED_SEED))
	fmt.Fprintf(h, "-%d", clientId)

	hashValue := h.Sum64()
	return int(hashValue % uint64(amountNodes))
}

// GetTargetNodeByWord mapea una palabra a un nodo 0..amount-1 de forma determinista.
// Se usa para shardear los candidatos de Q3 por hash de palabra.
func GetTargetNodeByWord(word string, amount int) int {
	h := fnv.New64a()
	h.Write([]byte(FIXED_SEED))
	fmt.Fprintf(h, "-%s", word)

	hashValue := h.Sum64()
	return int(hashValue % uint64(amount))
}

// GetTargetNodeByArticleID mapea un article ID a un nodo 0..amount-1 de forma determinista.
// Se usa para distribuir artículos entre instancias de workers stateless.
func GetTargetNodeByArticleID(articleID string, amount int) int {
	h := fnv.New64a()
	h.Write([]byte(FIXED_SEED))
	fmt.Fprintf(h, "-%s", articleID)

	hashValue := h.Sum64()
	return int(hashValue % uint64(amount))
}

func GenerateClientId(gatewayID uint16) uint64 {
	var b [8]byte
	rand.Read(b[:])
	clientMask := (uint64(1) << CLIENT_BITS) - 1
	randomPart := binary.BigEndian.Uint64(b[:]) & clientMask
	return (uint64(gatewayID) << CLIENT_BITS) | randomPart
}

func ExtractGatewayId(clientID uint64) uint16 {
	return uint16(clientID >> CLIENT_BITS)
}
