package ratecoordinator

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"
)

func freePorts(t *testing.T, n int) []int {
	t.Helper()
	ports := make([]int, n)
	listeners := make([]net.Listener, n)
	for i := range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("no se pudo reservar puerto: %v", err)
		}
		listeners[i] = l
		ports[i] = l.Addr().(*net.TCPAddr).Port
	}
	for _, l := range listeners {
		l.Close()
	}
	return ports
}

type testCluster struct {
	t            *testing.T
	electionPort []int
	ratePort     []int
	stateDirs    []string
	nodes        []*RateCoordinator
}

func newTestCluster(t *testing.T, amount int, stateDirs []string) *testCluster {
	c := &testCluster{
		t:            t,
		electionPort: freePorts(t, amount),
		ratePort:     freePorts(t, amount),
		stateDirs:    stateDirs,
		nodes:        make([]*RateCoordinator, amount),
	}
	if c.stateDirs == nil {
		for range amount {
			c.stateDirs = append(c.stateDirs, t.TempDir())
		}
	}
	t.Cleanup(c.stopAll)
	return c
}

func (c *testCluster) newNode(id int) *RateCoordinator {
	rc, err := New(Config{
		ID:                        id,
		PeerAmount:                len(c.nodes),
		ConnectionAttempts:        1,
		ConnectionAttemptsDelayMs: 10,
		ElectionTimeoutSec:        1,
		CoordinatorTimeoutSec:     1,
		InitialWaitTimeSec:        0,
		HeartbeatInterval:         50 * time.Millisecond,
		LeaderTimeout:             600 * time.Millisecond,
		SyncWindow:                400 * time.Millisecond,
		MaxPause:                  10 * time.Second,
		StateDir:                  c.stateDirs[id],
		ElectionAddr:              func(peer int) string { return fmt.Sprintf("127.0.0.1:%d", c.electionPort[peer]) },
		RateAddr:                  func(peer int) string { return fmt.Sprintf("127.0.0.1:%d", c.ratePort[peer]) },
		ElectionListenAddr:        fmt.Sprintf("127.0.0.1:%d", c.electionPort[id]),
		RateListenAddr:            fmt.Sprintf("127.0.0.1:%d", c.ratePort[id]),
	})
	if err != nil {
		c.t.Fatalf("New(%d): %v", id, err)
	}
	c.nodes[id] = rc
	return rc
}

func (c *testCluster) startAll() {
	for id := range c.nodes {
		c.newNode(id).Start()
	}
}

func (c *testCluster) stop(id int) {
	if c.nodes[id] != nil {
		c.nodes[id].Stop()
		c.nodes[id] = nil
	}
}

func (c *testCluster) stopAll() {
	for id := range c.nodes {
		c.stop(id)
	}
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout esperando: %s", what)
}

// Espera a que todos los nodos vivos puedan descargar (hay lider confirmado) y devuelve el lider.
func (c *testCluster) waitReady() int {
	c.t.Helper()
	leader := -1
	eventually(c.t, 15*time.Second, "lider confirmado y replicas listas", func() bool {
		leader = -1
		for id, n := range c.nodes {
			if n == nil {
				continue
			}
			if !n.Confirmed() {
				return false
			}
			if n.IsLeader() {
				leader = id
			}
		}
		return leader >= 0
	})
	return leader
}

func waitAllowed(t *testing.T, rc *RateCoordinator, timeout time.Duration) time.Time {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := rc.WaitAllowed(ctx); err != nil {
		t.Fatalf("WaitAllowed: %v", err)
	}
	return time.Now()
}

func TestElectsHighestIDAndConfirmsReplicas(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	c.startAll()
	if leader := c.waitReady(); leader != 2 {
		t.Fatalf("lider esperado 2, obtenido %d", leader)
	}
}

func TestWithoutLeaderNobodyDownloads(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	rc := c.newNode(0) // sin Start: no hay lider
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := rc.WaitAllowed(ctx); err == nil {
		t.Fatal("sin lider confirmado WaitAllowed no deberia permitir descargar")
	}
}

// Espera a que todos los nodos vivos hayan adoptado la misma pausa y la devuelve. Entre que el
// lider la fija y las replicas la reciben pasan unos ms (requests "en vuelo"): la garantia es
// que, una vez adoptada, nadie descarga antes de que venza.
func (c *testCluster) waitPauseAdopted(leader int) int64 {
	c.t.Helper()
	var until int64
	eventually(c.t, 3*time.Second, "todos adoptan la misma pausa", func() bool {
		until = c.nodes[leader].PauseUntil()
		if until <= nowMs() {
			return false
		}
		for _, n := range c.nodes {
			if n != nil && n.PauseUntil() != until {
				return false
			}
		}
		return true
	})
	return until
}

func (c *testCluster) assertNobodyDownloadsBefore(until int64) {
	c.t.Helper()
	for id, n := range c.nodes {
		if n == nil {
			continue
		}
		if allowedAt := waitAllowed(c.t, n, 10*time.Second); allowedAt.UnixMilli() < until {
			c.t.Fatalf("nodo %d pudo descargar %dms antes de terminar la pausa", id, until-allowedAt.UnixMilli())
		}
	}
}

func TestReplicaReportPausesEveryNode(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	c.startAll()
	leader := c.waitReady()

	pause := 700 * time.Millisecond
	reportedAt := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.nodes[0].ReportRateLimited(ctx, pause); err != nil {
		t.Fatalf("ReportRateLimited: %v", err)
	}
	until := c.waitPauseAdopted(leader)
	if got := time.UnixMilli(until).Sub(reportedAt); got < pause-50*time.Millisecond {
		t.Fatalf("la pausa fijada (%v) es menor que el Retry-After (%v)", got, pause)
	}
	c.assertNobodyDownloadsBefore(until)
}

func TestLeaderReportPausesReplicas(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	c.startAll()
	leader := c.waitReady()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.nodes[leader].ReportRateLimited(ctx, 600*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	c.assertNobodyDownloadsBefore(c.waitPauseAdopted(leader))
}

func TestReportThatDoesNotExtendIsStillAcknowledged(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	c.startAll()
	c.waitReady()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.nodes[0].ReportRateLimited(ctx, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	until := c.nodes[1].PauseUntil()
	// Un reporte mas corto no acorta la pausa, pero igual se responde.
	if err := c.nodes[0].ReportRateLimited(ctx, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if got := c.nodes[1].PauseUntil(); got != until {
		t.Fatalf("la pausa cambio de %d a %d", until, got)
	}
}

func TestMaxPauseCapsRetryAfter(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	c.startAll()
	leader := c.waitReady()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	before := time.Now()
	if err := c.nodes[1-leader].ReportRateLimited(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if until := time.UnixMilli(c.nodes[leader].PauseUntil()); until.Sub(before) > 11*time.Second {
		t.Fatalf("la pausa (%v) supera MaxPause", until.Sub(before))
	}
}

func TestLeaderFailoverKeepsPause(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	c.startAll()
	c.waitReady()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.nodes[0].ReportRateLimited(ctx, 4*time.Second); err != nil {
		t.Fatal(err)
	}
	until := c.nodes[0].PauseUntil()
	eventually(t, 2*time.Second, "nodo 1 adopta la pausa", func() bool { return c.nodes[1].PauseUntil() == until })

	c.stop(2) // cae el lider
	newLeader := c.waitReady()
	if newLeader != 1 {
		t.Fatalf("nuevo lider esperado 1, obtenido %d", newLeader)
	}
	if got := c.nodes[newLeader].PauseUntil(); got < until {
		t.Fatalf("el nuevo lider perdio la pausa: %d < %d", got, until)
	}
	for _, id := range []int{0, 1} {
		if allowedAt := waitAllowed(t, c.nodes[id], 10*time.Second); allowedAt.UnixMilli() < until {
			t.Fatalf("nodo %d descargo antes de terminar la pausa", id)
		}
	}
}

func TestPauseSurvivesFullClusterRestart(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	c := newTestCluster(t, 3, dirs)
	c.startAll()
	c.waitReady()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.nodes[1].ReportRateLimited(ctx, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	until := c.nodes[1].PauseUntil()
	c.stopAll() // caen todos los downloaders

	c2 := newTestCluster(t, 3, dirs)
	c2.startAll()
	c2.waitReady()
	for id, n := range c2.nodes {
		if allowedAt := waitAllowed(t, n, 10*time.Second); allowedAt.UnixMilli() < until {
			t.Fatalf("nodo %d descargo antes de terminar la pausa recuperada del disco", id)
		}
	}
}

func TestNewLeaderLearnsPauseKnownOnlyByAReplica(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir()}
	// El nodo 0 (replica) conoce una pausa que el nodo 1 (futuro lider) no tiene en disco.
	until := time.Now().Add(1500 * time.Millisecond).UnixMilli()
	if err := NewPauseStore(dirs[0], false).Save(until); err != nil {
		t.Fatal(err)
	}
	c := newTestCluster(t, 2, dirs)
	c.startAll()
	leader := c.waitReady()
	if leader != 1 {
		t.Fatalf("lider esperado 1, obtenido %d", leader)
	}
	if got := c.nodes[1].PauseUntil(); got != until {
		t.Fatalf("el lider deberia haber adoptado la pausa de la replica: %d != %d", got, until)
	}
	if allowedAt := waitAllowed(t, c.nodes[1], 10*time.Second); allowedAt.UnixMilli() < until {
		t.Fatal("el lider descargo antes de terminar la pausa de la replica")
	}
	if _, err := os.Stat(dirs[1]); err != nil {
		t.Fatal(err)
	}
}

func TestStopUnblocksWaiters(t *testing.T) {
	c := newTestCluster(t, 2, nil)
	rc := c.newNode(0) // sin lider: WaitAllowed bloquea
	done := make(chan error, 1)
	go func() { done <- rc.WaitAllowed(context.Background()) }()
	time.Sleep(100 * time.Millisecond)
	rc.Stop()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("WaitAllowed deberia devolver error tras Stop")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Stop no desbloqueo a WaitAllowed")
	}
	c.nodes[0] = nil
}
