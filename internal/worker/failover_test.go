package worker

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"fabrenetes/internal/api"
	"fabrenetes/internal/coordinator"
)

func TestClockFailoverAfterHeartbeatLoss(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("the clock demo requires Node.js")
	}
	clock, err := filepath.Abs("../../demo/clock")
	if err != nil {
		t.Fatal(err)
	}
	cluster := coordinator.New(time.Second).Handler()
	var disconnected atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if disconnected.Load() && r.URL.Path == "/workers/b/heartbeat" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		cluster.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	for _, id := range []string{"a", "b", "c"} {
		config := testConfig(server.URL)
		config.ID = id
		config.DataDir = t.TempDir()
		config.HeartbeatInterval = 20 * time.Millisecond
		cancel, done := startWorker(t, config)
		t.Cleanup(func() {
			cancel()
			err := awaitWorker(t, done)
			if err != nil {
				t.Error(err)
			}
		})
	}
	waitForState(t, "three registered workers", func() bool {
		var workers api.WorkersResponse
		stateRequest(t, http.MethodGet, server.URL+"/workers", nil, http.StatusOK, &workers)
		return len(workers.Workers) == 3
	})
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	err = listener.Close()
	if err != nil {
		t.Fatal(err)
	}
	spec := api.ServiceSpec{Name: "clock", Command: node, Args: []string{clock}, Replicas: 2, Port: port}
	var service api.Service
	stateRequest(t, http.MethodPost, server.URL+"/services", spec, http.StatusCreated, &service)
	endpoint := server.URL + service.Endpoint + "time"
	before := clockPair(t, endpoint, "a", "b")
	disconnected.Store(true)
	after := clockPair(t, endpoint, "a", "c")
	if after["a"] != before["a"] || after["c"].Instance == before["b"].Instance {
		t.Fatalf("unexpected replacement: before=%+v, after=%+v", before, after)
	}
	err = syscall.Kill(before["b"].PID, 0)
	if err != nil {
		t.Fatalf("disconnected clock stopped before its worker could receive the new assignment: %v", err)
	}
	disconnected.Store(false)
	waitForState(t, "reconnected worker to stop its retired clock", func() bool {
		return syscall.Kill(before["b"].PID, 0) == syscall.ESRCH
	})
	converged := clockPair(t, endpoint, "a", "c")
	if converged["a"] != after["a"] || converged["c"] != after["c"] {
		t.Fatalf("reconnection replaced a healthy clock: %+v", converged)
	}
}

type clockReply struct {
	Worker   string
	Instance string
	PID      int
}

func clockPair(t *testing.T, endpoint, first, second string) map[string]clockReply {
	t.Helper()
	pair := make(map[string]clockReply)
	waitForState(t, "clock route to reach "+first+" and "+second, func() bool {
		clear(pair)
		for range 2 {
			status, headers, body, err := workflowRequest(http.MethodGet, endpoint, nil)
			if err != nil || status != http.StatusOK {
				return false
			}
			var clock clockReply
			err = json.Unmarshal(body, &clock)
			if err != nil || clock.PID <= 0 || clock.Worker != headers.Get("Fabrenetes-Worker") || clock.Instance != headers.Get("Fabrenetes-Instance") {
				return false
			}
			pair[clock.Worker] = clock
		}
		return pair[first].PID > 0 && pair[second].PID > 0
	})
	return pair
}
