package leaderelection

// import (
// 	"fmt"
// 	"net"
// 	"sync"
// 	"testing"
// 	"time"
// )

// // Rol vacio: los tests solo miran quien es el lider.
// type noopRole struct{}

// func (noopRole) Start() {}
// func (noopRole) Stop()  {}

// func freePorts(t *testing.T, n int) []int {
// 	t.Helper()
// 	ports := make([]int, n)
// 	listeners := make([]net.Listener, n)
// 	for i := range n {
// 		l, err := net.Listen("tcp", "127.0.0.1:0")
// 		if err != nil {
// 			t.Fatalf("no se pudo reservar puerto: %v", err)
// 		}
// 		listeners[i] = l
// 		ports[i] = l.Addr().(*net.TCPAddr).Port
// 	}
// 	for _, l := range listeners {
// 		l.Close()
// 	}
// 	return ports
// }

// type cluster struct {
// 	t     *testing.T
// 	ports []int
// 	nodes []*Bully
// 	wg    sync.WaitGroup
// }

// func newCluster(t *testing.T, amount int) *cluster {
// 	c := &cluster{t: t, ports: freePorts(t, amount), nodes: make([]*Bully, amount)}
// 	for i := range amount {
// 		c.start(i)
// 	}
// 	t.Cleanup(c.stopAll)
// 	return c
// }

// func (c *cluster) start(id int) {
// 	cfg := Config{
// 		ID:                        id,
// 		PeerAmount:                len(c.ports),
// 		ConnectionAttempts:        1,
// 		ConnectionAttemptsDelayMs: 10,
// 		ElectionTimeoutSec:        1,
// 		CoordinatorTimeoutSec:     1,
// 		InitialWaitTimeSec:        0,
// 		PeerAddr:                  func(peer int) string { return fmt.Sprintf("127.0.0.1:%d", c.ports[peer]) },
// 	}
// 	b, err := New(cfg, Hooks{
// 		NewLeaderRole:   func(*Bully) Role { return noopRole{} },
// 		NewFollowerRole: func(*Bully, int32) Role { return noopRole{} },
// 	})
// 	if err != nil {
// 		c.t.Fatalf("New(%d): %v", id, err)
// 	}
// 	c.nodes[id] = b
// 	c.wg.Add(1)
// 	go func() {
// 		defer c.wg.Done()
// 		_ = b.Start()
// 	}()
// }

// func (c *cluster) stop(id int) {
// 	c.nodes[id].Stop()
// }

// func (c *cluster) stopAll() {
// 	for _, n := range c.nodes {
// 		if n != nil {
// 			n.Stop()
// 		}
// 	}
// 	c.wg.Wait()
// }

// func (c *cluster) waitLeader(expected int32, alive ...int) {
// 	c.t.Helper()
// 	deadline := time.Now().Add(15 * time.Second)
// 	for time.Now().Before(deadline) {
// 		ok := true
// 		for _, id := range alive {
// 			if c.nodes[id].LeaderID() != expected {
// 				ok = false
// 				break
// 			}
// 		}
// 		if ok {
// 			return
// 		}
// 		time.Sleep(50 * time.Millisecond)
// 	}
// 	got := map[int]int32{}
// 	for _, id := range alive {
// 		got[id] = c.nodes[id].LeaderID()
// 	}
// 	c.t.Fatalf("se esperaba lider %d en %v, hay %v", expected, alive, got)
// }

// func TestElection_HighestIDWins(t *testing.T) {
// 	c := newCluster(t, 3)
// 	c.waitLeader(2, 0, 1, 2)
// 	if !c.nodes[2].IsLeader() || c.nodes[0].IsLeader() {
// 		t.Fatalf("solo el nodo 2 deberia ser lider")
// 	}
// }

// func TestElection_LeaderDeathTriggersReelection(t *testing.T) {
// 	c := newCluster(t, 3)
// 	c.waitLeader(2, 0, 1, 2)

// 	c.stop(2)
// 	c.nodes[1].RequestElection()
// 	c.waitLeader(1, 0, 1)
// }

// func TestElection_NonStrictStartsWithMissingPeers(t *testing.T) {
// 	// Solo arranca el nodo 0 de un cluster de 3: sin peers alcanzables se proclama lider.
// 	ports := freePorts(t, 3)
// 	b, err := New(Config{
// 		ID:                        0,
// 		PeerAmount:                3,
// 		ConnectionAttempts:        1,
// 		ConnectionAttemptsDelayMs: 10,
// 		ElectionTimeoutSec:        1,
// 		CoordinatorTimeoutSec:     1,
// 		PeerAddr:                  func(peer int) string { return fmt.Sprintf("127.0.0.1:%d", ports[peer]) },
// 	}, Hooks{
// 		NewLeaderRole:   func(*Bully) Role { return noopRole{} },
// 		NewFollowerRole: func(*Bully, int32) Role { return noopRole{} },
// 	})
// 	if err != nil {
// 		t.Fatal(err)
// 	}
// 	done := make(chan struct{})
// 	go func() {
// 		defer close(done)
// 		_ = b.Start()
// 	}()
// 	deadline := time.Now().Add(10 * time.Second)
// 	for time.Now().Before(deadline) && !b.IsLeader() {
// 		time.Sleep(50 * time.Millisecond)
// 	}
// 	if !b.IsLeader() {
// 		t.Fatalf("el nodo 0 deberia ser lider, lider=%d", b.LeaderID())
// 	}
// 	b.Stop()
// 	<-done
// }

// func TestElection_StrictFailsWithMissingPeers(t *testing.T) {
// 	ports := freePorts(t, 2)
// 	b, err := New(Config{
// 		ID:                        0,
// 		PeerAmount:                2,
// 		ConnectionAttempts:        1,
// 		ConnectionAttemptsDelayMs: 10,
// 		StrictPeers:               true,
// 		PeerAddr:                  func(peer int) string { return fmt.Sprintf("127.0.0.1:%d", ports[peer]) },
// 	}, Hooks{
// 		NewLeaderRole:   func(*Bully) Role { return noopRole{} },
// 		NewFollowerRole: func(*Bully, int32) Role { return noopRole{} },
// 	})
// 	if err != nil {
// 		t.Fatal(err)
// 	}
// 	defer b.Stop()
// 	if err := b.Start(); err == nil {
// 		t.Fatal("Start deberia fallar con un peer inalcanzable en modo estricto")
// 	}
// }
