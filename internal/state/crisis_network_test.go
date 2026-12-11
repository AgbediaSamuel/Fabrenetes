package state

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"

	"fabrenetes/internal/api"
)

type crisisNetwork struct {
	mu       sync.Mutex
	isolated string
	peer     string
	blocked  int
	open     map[*crisisConnection]bool
}

type crisisConnection struct {
	net.Conn
	network  *crisisNetwork
	from, to string
}

func startCrisisCluster(t *testing.T) ([]*testNode, api.StateGroup, *crisisNetwork) {
	t.Helper()
	network := &crisisNetwork{open: make(map[*crisisConnection]bool)}
	nodes, groups := startClusterWith(t, network.configure, "dictionary")
	return nodes, groups[0], network
}

func (n *crisisNetwork) configure(m *Manager) {
	dial := m.dial
	m.dial = func(ctx context.Context, protocol, address string) (net.Conn, error) {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.cut(m.address, address) {
			n.blocked++
			return nil, fmt.Errorf("test network partition between %s and %s", m.address, address)
		}
		conn, err := dial(ctx, protocol, address)
		if err != nil {
			return nil, err
		}
		tracked := &crisisConnection{Conn: conn, network: n, from: m.address, to: address}
		n.open[tracked] = true
		return tracked, nil
	}
	m.client.Transport = &http.Transport{DialContext: m.dial}
}

func (n *crisisNetwork) cut(from, to string) bool {
	return from != to && ((from == n.isolated && (n.peer == "" || n.peer == to)) ||
		(to == n.isolated && (n.peer == "" || n.peer == from)))
}

func (n *crisisNetwork) split(node *testNode) {
	n.partition(node.address, "")
}

func (n *crisisNetwork) partition(address, peer string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.isolated, n.peer = address, peer
	for conn := range n.open {
		if n.cut(conn.from, conn.to) {
			conn.Conn.Close()
			delete(n.open, conn)
		}
	}
}

func (n *crisisNetwork) blockedDials() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.blocked
}

func (n *crisisNetwork) heal() {
	n.mu.Lock()
	n.isolated, n.peer = "", ""
	n.mu.Unlock()
}

func (conn *crisisConnection) Close() error {
	conn.network.mu.Lock()
	delete(conn.network.open, conn)
	conn.network.mu.Unlock()
	return conn.Conn.Close()
}
