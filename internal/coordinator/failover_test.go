package coordinator

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"fabrenetes/internal/api"
)

func TestFailoverRetiresOnlyTheUnreachableCopy(t *testing.T) {
	s := New(10 * time.Second)
	now := time.Now()
	s.now = func() time.Time { return now }
	h := s.Handler()
	a := registerWorker(t, h, "a")
	b := registerWorker(t, h, "b")
	c := registerWorker(t, h, "c")
	service := createService(t, h, api.ServiceSpec{Name: "clock", Command: "clock", Replicas: 2, Port: 9001})
	old := api.InstanceStatus{ID: service.Instances[1].ID, Status: "running", PID: 20, Port: 9001, Restarts: 4}
	heartbeatWorker(t, h, b, []api.InstanceStatus{old})
	stop := sendRequest(h, http.MethodPost, "/services/clock/instances/"+old.ID+"/stop", "")
	if stop.Code != http.StatusAccepted {
		t.Fatal(stop.Body.String())
	}
	now = now.Add(9 * time.Second)
	heartbeatWorker(t, h, a, nil)
	if len(heartbeatWorker(t, h, c, nil).Assignments) != 0 {
		t.Fatal("started a replacement before the heartbeat timeout")
	}
	now = now.Add(time.Second)
	assignments := heartbeatWorker(t, h, c, nil).Assignments
	if len(assignments) != 1 || assignments[0].ID == old.ID || assignments[0].StopID != "" {
		t.Fatalf("expected a fresh assignment on the spare: %+v", assignments)
	}
	copies := listServices(t, h)[0].Instances
	if len(copies) != 2 || copies[0] != service.Instances[0] || copies[1].WorkerID != c.ID || copies[1].InstanceStatus != (api.InstanceStatus{ID: assignments[0].ID, Status: "pending"}) {
		t.Fatalf("unexpected placement after failover: %+v", copies)
	}
	report := api.InstanceStatus{ID: copies[1].ID, Status: "running", PID: 30, Port: 9002}
	heartbeatWorker(t, h, c, []api.InstanceStatus{report})
	returning := heartbeatWorker(t, h, b, []api.InstanceStatus{old})
	current := listServices(t, h)[0].Instances[1]
	if len(returning.Assignments) != 0 || current.InstanceStatus != report || current.WorkerID != c.ID {
		t.Fatalf("returning worker reclaimed its retired assignment: %+v, %+v", returning, current)
	}
}

func TestRestoredOwnerGetsOneTimeoutToRejoin(t *testing.T) {
	directory := t.TempDir()
	first := New(10 * time.Second)
	err := first.ConfigureData(directory)
	if err != nil {
		t.Fatal(err)
	}
	registerWorker(t, first.Handler(), "old")
	old := createService(t, first.Handler(), api.ServiceSpec{Name: "clock", Command: "clock", Replicas: 1}).Instances[0]
	now := time.Now()
	s := New(10 * time.Second)
	s.now = func() time.Time { return now }
	err = s.ConfigureData(directory)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	h := s.Handler()
	spare := registerWorker(t, h, "spare")
	now = now.Add(9 * time.Second)
	if len(heartbeatWorker(t, h, spare, nil).Assignments) != 0 {
		t.Fatal("premature replacement after coordinator restart")
	}
	now = now.Add(time.Second)
	s.dataDir = filepath.Join(directory, "missing")
	failed := sendJSON(t, h, http.MethodPost, "/workers/spare/heartbeat", api.HeartbeatRequest{SessionID: spare.SessionID})
	current := listServices(t, h)[0].Instances[0]
	if failed.Code != http.StatusInternalServerError || current.ID != old.ID || current.WorkerID != old.WorkerID {
		t.Fatal("published a replacement before it was saved")
	}
	s.dataDir = directory
	next := heartbeatWorker(t, h, spare, nil).Assignments
	if len(next) != 1 || next[0].ID == old.ID {
		t.Fatalf("did not replace the missing owner: %+v", next)
	}
	restarted := New(time.Minute)
	err = restarted.ConfigureData(directory)
	if err != nil {
		t.Fatal(err)
	}
	saved := listServices(t, restarted.Handler())[0].Instances[0]
	if saved.ID != next[0].ID || saved.WorkerID != spare.ID {
		t.Fatalf("lost replacement after coordinator restart: %+v", saved)
	}
}

func TestManagedStopMovesStatelessWorkAndKeepsDictionaryMembers(t *testing.T) {
	fakeMultipass(t)
	s := New(time.Minute)
	err := s.ConfigureVMs(context.Background(), []string{"worker-a"}, VMCommands{})
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	a := registerStateWorker(t, h, "worker-a", "localhost:9101")
	registerStateWorker(t, h, "worker-b", "localhost:9102")
	registerStateWorker(t, h, "worker-c", "localhost:9103")
	state := createService(t, h, api.ServiceSpec{Name: "notes", Command: "notes", Replicas: 3, Stateful: true})
	clock := createService(t, h, api.ServiceSpec{Name: "clock", Command: "clock", Replicas: 1})
	stop := sendRequest(h, http.MethodPost, "/workers/"+a.ID+"/stop", "")
	if stop.Code != http.StatusNoContent {
		t.Fatal(stop.Body.String())
	}
	services := listServices(t, h)
	replacement := services[0].Instances[0]
	if replacement.WorkerID != "worker-b" || replacement.ID == clock.Instances[0].ID {
		t.Fatalf("managed stop did not move stateless work: %+v", replacement)
	}
	for i, copy := range services[1].Instances {
		if copy.ID != state.Instances[i].ID || copy.WorkerID != state.Instances[i].WorkerID {
			t.Fatalf("reassigned a fixed dictionary member: %+v", copy)
		}
	}
}

func TestManagedStopKeepsANewerSession(t *testing.T) {
	s := New(time.Minute)
	h := s.Handler()
	previous := registerWorker(t, h, "a")
	registerWorker(t, h, "b")
	old := createService(t, h, api.ServiceSpec{Name: "clock", Command: "clock", Replicas: 1}).Instances[0]
	current := registerWorker(t, h, "a")
	err := s.workerStopped(previous.ID, previous.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	assignments := heartbeatWorker(t, h, current, nil).Assignments
	if len(assignments) != 1 || assignments[0].ID != old.ID {
		t.Fatalf("a stop for an older session replaced the current assignment: %+v", assignments)
	}
}
