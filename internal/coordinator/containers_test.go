package coordinator

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fabrenetes/internal/api"
)

func TestContainerPlacementAndRestore(t *testing.T) {
	s := New(time.Minute)
	data := t.TempDir()
	err := s.ConfigureData(data)
	if err != nil {
		t.Fatal(err)
	}
	err = s.ConfigurePackages(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	handler := s.Handler()
	image := uploadImageFiles(t, handler, uploadPart{"file", "clock.tar", "saved image"})
	registerStateWorker(t, handler, "a", "localhost:9100")
	service := createService(t, handler, api.ServiceSpec{Name: "clock", Image: image, Replicas: 1})
	if service.Instances[0].WorkerID != "" {
		t.Fatal("assigned an image to a process-only worker")
	}
	stateful := api.ServiceSpec{Name: "notes", Image: image, Replicas: 3, Stateful: true}
	for i, id := range []string{"b", "c", "d"} {
		response := sendJSON(t, handler, http.MethodPost, "/workers", api.RegisterRequest{
			ID: id, Hostname: id, Containers: true, StateAddress: fmt.Sprintf("localhost:%d", 9101+i),
		})
		if response.Code != http.StatusCreated {
			t.Fatal(response.Body.String())
		}
		if i == 0 {
			var worker api.Worker
			err = json.Unmarshal(response.Body.Bytes(), &worker)
			if err != nil || !worker.Containers {
				t.Fatalf("registered worker: %+v, %v", worker, err)
			}
			assignments := heartbeatWorker(t, handler, worker, nil).Assignments
			if len(assignments) != 1 || assignments[0].Image != image || assignments[0].Command != "" {
				t.Fatalf("image assignment: %+v", assignments)
			}
		}
		if i == 1 {
			response = sendJSON(t, handler, http.MethodPost, "/services", stateful)
			if response.Code != http.StatusConflict {
				t.Fatalf("stateful placement included a process-only worker: %s", response.Body.String())
			}
		}
	}
	notes := createService(t, handler, stateful)
	for _, member := range notes.State.Members {
		if member.ID == "a" {
			t.Fatal("dictionary member cannot run its container")
		}
	}
	restarted := New(time.Minute)
	err = restarted.ConfigureData(data)
	if err != nil || restarted.services["clock"].Image != image || restarted.services["notes"].State == nil || restarted.services["notes"].State.ID != notes.State.ID {
		t.Fatalf("restore container services: %+v, %v", restarted.services, err)
	}
	before := listServices(t, handler)[0].Instances[0]
	members := make(map[string]string)
	for _, instance := range notes.Instances {
		members[instance.WorkerID] = instance.ID
	}
	for i, next := range []string{"c", "d", ""} {
		id := before.WorkerID
		worker := registerStateWorker(t, handler, id, fmt.Sprintf("localhost:%d", 9101+i))
		assignments := heartbeatWorker(t, handler, worker, nil).Assignments
		if len(assignments) != 1 || assignments[0].ID != members[id] || assignments[0].State == nil || assignments[0].State.ID != notes.State.ID {
			t.Fatalf("lost container support changed fixed dictionary membership: %+v", assignments)
		}
		after := listServices(t, handler)[0].Instances[0]
		if after.ID == before.ID || after.WorkerID != next || after.Status != "pending" {
			t.Fatalf("stateless image after %s lost Podman: %+v", id, after)
		}
		before = after
	}
}

func TestContainerRequiresASingleUploadedImage(t *testing.T) {
	s := New(time.Minute)
	err := s.ConfigurePackages(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	handler := s.Handler()
	image := uploadImageFiles(t, handler, uploadPart{"file", "clock.tar", "image"})
	multiple := uploadImageFiles(t, handler, uploadPart{"file", "a", "first"}, uploadPart{"file", "b", "second"})
	for _, spec := range []api.ServiceSpec{
		{Image: "missing"}, {Image: multiple}, {Image: image, Package: image}, {Image: image, Args: []string{"--port"}},
	} {
		spec.Name, spec.Replicas = "clock", 1
		response := sendJSON(t, handler, http.MethodPost, "/services", spec)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("accepted invalid image spec %+v: %s", spec, response.Body.String())
		}
	}
}

func uploadImageFiles(t *testing.T, handler http.Handler, files ...uploadPart) string {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, packageForm(t, files...))
	if response.Code != http.StatusCreated {
		t.Fatal(response.Body.String())
	}
	var upload api.Package
	err := json.Unmarshal(response.Body.Bytes(), &upload)
	if err != nil {
		t.Fatal(err)
	}
	return upload.ID
}
