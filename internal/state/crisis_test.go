package state

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"fabrenetes/internal/api"
)

var crisisSeed = flag.Int64("crisis-seed", 1, "seed for dictionary fault and workload choices")
var crisisRounds = flag.Int("crisis-rounds", 1, "number of split, stop and recovery cycles")
var crisisClients = flag.Int("crisis-clients", 3, "number of clients writing across the three workers")

func TestDictionaryCrisis(t *testing.T) {
	if *crisisRounds < 1 || *crisisClients < 1 {
		t.Fatal("crisis-rounds and crisis-clients must be positive")
	}
	t.Logf("Run these fault choices again with go test ./internal/state -run '^TestDictionaryCrisis$' -count=1 -v -args -crisis-seed=%d -crisis-rounds=%d -crisis-clients=%d", *crisisSeed, *crisisRounds, *crisisClients)
	nodes, group, network := startCrisisCluster(t)
	random := rand.New(rand.NewSource(*crisisSeed))
	awaitLeader(t, nodes, group.ID)

	load, stop := startCrisisWriters(t, nodes, group.ID, random, http.DefaultClient)

	for round := range *crisisRounds {
		leader := awaitLeader(t, nodes, group.ID)
		isolated := nodes[leader]
		if round%2 == 1 {
			isolated = nodes[(leader+1+random.Intn(2))%len(nodes)]
		}
		var pair []*testNode
		for _, index := range random.Perm(len(nodes)) {
			if nodes[index] != isolated {
				pair = append(pair, nodes[index])
			}
		}
		stopped, survivor := pair[0], pair[1]
		key := fmt.Sprintf("round-%d", round+1)
		expectRequest(t, isolated, group.ID, http.MethodPut, key, "1", http.StatusNoContent)
		t.Logf("round %d: leader %s; isolate %s; stop %s; reconnect %s; restart %s", round+1, nodes[leader].id, isolated.id, stopped.id, isolated.id, stopped.id)

		start := time.Now()
		network.split(isolated)
		expectRequest(t, isolated, group.ID, http.MethodPut, key+"-isolated", "1", http.StatusServiceUnavailable)
		awaitLeader(t, pair, group.ID)
		expectRequest(t, survivor, group.ID, http.MethodPut, key, "2", http.StatusNoContent)
		t.Logf("pair confirmed a write %s after the split", time.Since(start).Round(time.Millisecond))
		expectRequest(t, isolated, group.ID, http.MethodGet, key, "", http.StatusServiceUnavailable)

		stopTestNode(t, stopped)
		for _, node := range []*testNode{isolated, survivor} {
			expectRequest(t, node, group.ID, http.MethodPut, key+"-alone-"+node.id, "1", http.StatusServiceUnavailable)
		}
		t.Logf("with %s stopped, neither remaining member confirmed a write", stopped.id)
		start = time.Now()
		network.heal()
		awaitLeader(t, nodes, group.ID)
		expectRequest(t, isolated, group.ID, http.MethodGet, key, "", http.StatusOK, "2")
		expectRequest(t, isolated, group.ID, http.MethodPut, key, "3", http.StatusNoContent)
		t.Logf("restored pair confirmed a write %s after reconnecting", time.Since(start).Round(time.Millisecond))

		restartTestNode(t, stopped, []api.StateGroup{group})
		awaitValue(t, stopped, group.ID, key, "3")
	}

	stop()
	checkCrisisWrites(t, nodes, group.ID, load)
}

func startCrisisWriters(t *testing.T, nodes []*testNode, group string, random *rand.Rand, client *http.Client) ([]crisisWriter, func()) {
	t.Helper()
	if *crisisClients < 1 {
		t.Fatal("crisis-clients must be positive")
	}
	ctx, cancel := context.WithCancel(context.Background())
	var writers sync.WaitGroup
	load := make([]crisisWriter, *crisisClients)
	ready := make(chan error, len(load))
	for i := range load {
		node := nodes[i%len(nodes)]
		writer := &load[i]
		writer.endpoint = node.server.URL + "/state/" + group + "/values"
		writer.client = client
		writer.name = fmt.Sprintf("%s-client-%d", node.id, i)
		seed := random.Int63()
		writers.Add(1)
		go func() {
			defer writers.Done()
			writer.run(ctx, seed, ready)
		}()
	}
	stop := func() {
		cancel()
		writers.Wait()
	}
	t.Cleanup(stop)
	for range load {
		err := <-ready
		if err != nil {
			t.Fatal(err)
		}
	}
	return load, stop
}

func checkCrisisWrites(t *testing.T, nodes []*testNode, group string, load []crisisWriter) {
	t.Helper()
	awaitLeader(t, nodes, group)
	expectRequest(t, nodes[0], group, http.MethodPut, "finished", "true", http.StatusNoContent)
	var previous *dictionarySnapshot
	for _, node := range nodes {
		awaitValue(t, node, group, "finished", "true")
		dict := node.manager.groups[group].dictionary
		snapshot, err := dict.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		current := snapshot.(*dictionarySnapshot)
		if previous != nil && !reflect.DeepEqual(previous.values, current.values) {
			t.Fatalf("%s dictionary differs from the other recovered replicas", node.id)
		}
		previous = current
		for _, writer := range load {
			for _, write := range writer.confirmed {
				data, exists := current.values[write.key]
				if !exists || string(data) != write.value {
					t.Fatalf("%s lost confirmed write %s = %s, got %q", node.id, write.key, write.value, data)
				}
			}
		}
	}
	confirmed, unconfirmed := 0, 0
	for _, writer := range load {
		if writer.err != nil {
			t.Fatal(writer.err)
		}
		confirmed += len(writer.confirmed)
		unconfirmed += writer.unconfirmed
	}
	t.Logf("%d clients: %d writes confirmed and checked on all three replicas, %d unconfirmed", len(load), confirmed, unconfirmed)
}

type crisisWrite struct{ key, value string }

type crisisWriter struct {
	name, endpoint string
	client         *http.Client
	confirmed      []crisisWrite
	unconfirmed    int
	err            error
}

func (w *crisisWriter) run(ctx context.Context, seed int64, ready chan<- error) {
	random := rand.New(rand.NewSource(seed))
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for i := 0; ; i++ {
		write := crisisWrite{key: fmt.Sprintf("%s-%d", w.name, i), value: strconv.FormatInt(random.Int63(), 10)}
		status, err := w.put(ctx, write)
		if i == 0 {
			if status != http.StatusNoContent {
				ready <- fmt.Errorf("initial write from %s: HTTP %d, error %v", w.name, status, err)
				return
			}
			ready <- nil
		}
		switch {
		case status == http.StatusNoContent:
			w.confirmed = append(w.confirmed, write)
		case err != nil || status == http.StatusServiceUnavailable:
			w.unconfirmed++
		default:
			w.err = fmt.Errorf("write %s returned HTTP %d", write.key, status)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *crisisWriter) put(ctx context.Context, write crisisWrite) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, w.endpoint+"?key="+write.key, strings.NewReader(write.value))
	if err != nil {
		return 0, err
	}
	response, err := w.client.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode, nil
}
