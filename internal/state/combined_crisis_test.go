package state

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"fabrenetes/internal/api"

	"github.com/hashicorp/raft"
)

func TestDictionaryCombinedCrisis(t *testing.T) {
	nodes, group, network := startCrisisCluster(t)
	leader := awaitLeader(t, nodes, group.ID)
	random := rand.New(rand.NewSource(*crisisSeed))
	peer := nodes[(leader+1)%len(nodes)]
	survivors := []*testNode{nodes[leader], nodes[(leader+2)%len(nodes)]}
	if random.Intn(2) == 1 {
		peer, survivors[1] = survivors[1], peer
	}
	stopTestNode(t, peer)
	process, ready := startCrashPeer(t, peer, group)
	expectRequest(t, survivors[0], group.ID, http.MethodPut, "revision", "1", http.StatusNoContent)
	expectRequest(t, survivors[0], group.ID, http.MethodPut, "remove-me", "true", http.StatusNoContent)
	select {
	case err := <-ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("dictionary subprocess did not apply the initial writes")
	}
	primary := survivors[0].manager.groups[group.ID].node
	err := primary.LeadershipTransferToServer(raft.ServerID(peer.id), raft.ServerAddress(peer.address)).Error()
	if err != nil {
		t.Fatal(err)
	}
	awaitCondition(t, "dictionary subprocess did not take leadership", func() bool {
		for _, node := range survivors {
			_, leaderID := node.manager.groups[group.ID].node.LeaderWithID()
			if string(leaderID) != peer.id {
				return false
			}
		}
		return true
	})
	faults := &crisisRequests{}
	load, stop := startCrisisWriters(t, survivors, group.ID, random, &http.Client{Transport: faults})

	awaitCondition(t, "workload did not make progress before the crash", func() bool {
		return faults.healthy.Load() >= uint64(3*len(load))
	})
	err = process.Process.Kill()
	if err != nil {
		t.Fatal(err)
	}
	err = process.Wait()
	status, ok := process.ProcessState.Sys().(syscall.WaitStatus)
	if err == nil || !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL, got %v", err)
	}
	network.partition(survivors[0].address, survivors[1].address)
	faults.enable(true)
	for _, node := range survivors {
		expectRequest(t, node, group.ID, http.MethodPut, "isolated-"+node.id, "0", http.StatusServiceUnavailable)
		expectRequest(t, node, group.ID, http.MethodGet, "revision", "", http.StatusServiceUnavailable)
	}
	awaitCondition(t, "no overlapping partition, message loss and delay observed", func() bool {
		return faults.dropped.Load() > 0 && faults.delayed503.Load() > 0 && network.blockedDials() > 0
	})
	t.Logf("dictionary leader %s killed by SIGKILL; partitioned %s and %s: %d rejected inter-peer dials, %d dropped client PUTs, %d delayed client PUTs returned 503",
		peer.id, survivors[0].id, survivors[1].id, network.blockedDials(), faults.dropped.Load(), faults.delayed503.Load())
	faults.enable(false)
	if count := faults.acknowledged.Load(); count != 0 {
		t.Fatalf("%d writes accepted without a majority", count)
	}
	beforeHeal := faults.healthy.Load()
	start := time.Now()
	network.heal()
	awaitLeader(t, survivors, group.ID)
	expectRequest(t, survivors[0], group.ID, http.MethodPut, "revision", "2", http.StatusNoContent)
	expectRequest(t, survivors[0], group.ID, http.MethodDelete, "remove-me", "", http.StatusNoContent)
	t.Logf("surviving pair acknowledged an overwrite and a delete %s after healing", time.Since(start).Round(time.Millisecond))
	restartTestNode(t, peer, []api.StateGroup{group})
	awaitCondition(t, "client writes did not resume after healing", func() bool {
		return faults.healthy.Load() >= beforeHeal+uint64(3*len(load))
	})
	stop()
	checkCrisisWrites(t, nodes, group.ID, load)
	for _, node := range nodes {
		dict := node.manager.groups[group.ID].dictionary
		data, _ := dict.get("revision")
		_, exists := dict.get("remove-me")
		if string(data) != "2" || exists {
			t.Fatalf("%s did not retain the overwrite and delete", node.id)
		}
	}
}

func awaitCondition(t *testing.T, failure string, observed func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !observed() {
		if time.Now().After(deadline) {
			t.Fatal(failure)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type crisisRequests struct {
	mu           sync.RWMutex
	active       bool
	healthy      atomic.Uint64
	calls        atomic.Uint64
	dropped      atomic.Uint64
	delayed503   atomic.Uint64
	acknowledged atomic.Uint64
}

func (f *crisisRequests) enable(active bool) {
	f.mu.Lock()
	f.active = active
	f.mu.Unlock()
}

func (f *crisisRequests) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if !f.active {
		response, err := http.DefaultTransport.RoundTrip(r)
		if err == nil && response.StatusCode == http.StatusNoContent {
			f.healthy.Add(1)
		}
		return response, err
	}
	attempt := f.calls.Add(1) % 3
	switch attempt {
	case 0:
		r.Body.Close()
		f.dropped.Add(1)
		return nil, errors.New("injected dictionary request loss")
	case 1:
		time.Sleep(30 * time.Millisecond)
	}
	response, err := http.DefaultTransport.RoundTrip(r)
	if err == nil {
		if response.StatusCode == http.StatusNoContent {
			f.acknowledged.Add(1)
		}
		if attempt == 1 && response.StatusCode == http.StatusServiceUnavailable {
			f.delayed503.Add(1)
		}
	}
	return response, err
}

func startCrashPeer(t *testing.T, peer *testNode, group api.StateGroup) (*exec.Cmd, <-chan error) {
	t.Helper()
	data, err := json.Marshal(group)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrisisPeerProcess$")
	cmd.Env = append(os.Environ(), "crisis_group="+string(data), "crisis_peer="+peer.id, "crisis_directory="+peer.directory)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	err = cmd.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	ready := make(chan error, 1)
	go func() {
		line, err := bufio.NewReader(stdout).ReadString('\n')
		if err == nil && strings.TrimSpace(line) != "ready" {
			err = fmt.Errorf("subprocess reported %s", line)
		}
		ready <- err
	}()
	return cmd, ready
}

func TestCrisisPeerProcess(t *testing.T) {
	groupJSON := os.Getenv("crisis_group")
	if groupJSON == "" {
		t.Skip("started as a subprocess by TestDictionaryCombinedCrisis")
	}
	var group api.StateGroup
	err := json.Unmarshal([]byte(groupJSON), &group)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range group.Members {
		if member.ID == os.Getenv("crisis_peer") {
			node := &testNode{id: member.ID, address: member.Address, directory: os.Getenv("crisis_directory")}
			restartTestNode(t, node, []api.StateGroup{group})
			awaitValue(t, node, group.ID, "remove-me", "true")
			fmt.Println("ready")
			select {}
		}
	}
	t.Fatal("unknown subprocess peer")
}
