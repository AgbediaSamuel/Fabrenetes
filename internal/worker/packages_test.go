package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"fabrenetes/internal/api"
)

func TestRawPackageUsesPrivateWorkingCopies(t *testing.T) {
	payload := []byte("original")
	path := "sub dir/test#1%2F?.js"
	mux := http.NewServeMux()
	id := serveManifest(t, mux,
		api.PackageEntry{Path: "empty", Directory: true},
		api.PackageEntry{Path: path, Executable: true, SHA256: packageID(payload)},
	)
	mux.HandleFunc("GET /packages/{id}/files/{path...}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("path") != path {
			http.NotFound(w, r)
			return
		}
		w.Write(payload)
	})
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		mux.ServeHTTP(w, r)
	}))
	defer server.Close()
	store := &packageStore{baseURL: server.URL, dir: t.TempDir(), client: server.Client()}
	first, err := store.prepare(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(first, path)
	info, err := os.Stat(file)
	if err != nil || info.Mode()&0100 == 0 {
		t.Fatalf("missing executable: %v, %v", info, err)
	}
	info, err = os.Stat(filepath.Join(first, "empty"))
	if err != nil || !info.IsDir() {
		t.Fatalf("missing empty directory: %v, %v", info, err)
	}
	err = os.WriteFile(file, []byte("changed"), 0600)
	if err != nil {
		t.Fatal(err)
	}

	restarted := &packageStore{baseURL: server.URL, dir: store.dir, client: server.Client()}
	second, err := restarted.prepare(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(second, path))
	if err != nil || !bytes.Equal(got, payload) || downloads.Load() != 2 {
		t.Fatalf("fresh instance did not use the original cached files: %q, %d requests, %v", got, downloads.Load(), err)
	}
}

func TestFailedRawDownloadCanBeRetried(t *testing.T) {
	payload := []byte("ready")
	mux := http.NewServeMux()
	id := serveManifest(t, mux, api.PackageEntry{Path: "run", SHA256: packageID(payload)})
	var valid atomic.Bool
	mux.HandleFunc("GET /packages/{id}/files/run", func(w http.ResponseWriter, r *http.Request) {
		if valid.Load() {
			w.Write(payload)
			return
		}
		w.Write([]byte("partial"))
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	store := &packageStore{baseURL: server.URL, dir: t.TempDir(), client: server.Client()}
	_, err := store.prepare(context.Background(), id)
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("accepted damaged file: %v", err)
	}
	files, err := os.ReadDir(filepath.Join(store.dir, "packages"))
	if err != nil || len(files) != 0 {
		t.Fatalf("left partial cache: %v, %v", files, err)
	}
	valid.Store(true)
	_, err = store.prepare(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
}

func TestAssignmentRetriesTemporaryDownloadFailures(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
	}{
		{"unavailable", http.StatusServiceUnavailable},
		{"interrupted body", http.StatusOK},
		{"missing", http.StatusNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			mux := http.NewServeMux()
			assignment := testAssignment(t)
			assignment.Package = serveManifest(t, mux, api.PackageEntry{Path: "empty", Directory: true})
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) == 1 {
					if test.status == http.StatusOK {
						w.Header().Set("Content-Length", "16")
					}
					w.WriteHeader(test.status)
					return
				}
				mux.ServeHTTP(w, r)
			}))
			defer server.Close()
			store := &packageStore{baseURL: server.URL, dir: t.TempDir(), client: server.Client()}
			children := processes{instances: make(map[string]*process), ctx: context.Background(), packages: store}
			defer children.stop()
			work := []api.Assignment{assignment}
			if test.status == http.StatusNotFound {
				waitFor(t, func() bool {
					children.apply(work)
					return children.status()[0].Status == "failed"
				})
				children.apply(work)
				if children.instances[assignment.ID].preparing != nil || requests.Load() != 1 {
					t.Fatal("retried a missing package")
				}
				return
			}
			waitFor(t, func() bool {
				children.apply(work)
				return children.status()[0].Status == "running"
			})
			if requests.Load() != 2 {
				t.Fatalf("got %d manifest requests, want two", requests.Load())
			}
		})
	}
}

func TestPackagedRuntimeUsesPrivateDirectoriesAndRestarts(t *testing.T) {
	t.Setenv("test_process", "1")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := os.ReadFile(executable)
	if err != nil {
		t.Fatal(err)
	}
	initial := []byte("original")
	mux := http.NewServeMux()
	id := serveManifest(t, mux,
		api.PackageEntry{Path: "runtime/runner", Executable: true, SHA256: packageID(runtime)},
		api.PackageEntry{Path: "initial.txt", SHA256: packageID(initial)},
	)
	mux.HandleFunc("GET /packages/{id}/files/runtime/runner", func(w http.ResponseWriter, r *http.Request) {
		w.Write(runtime)
	})
	mux.HandleFunc("GET /packages/{id}/files/initial.txt", func(w http.ResponseWriter, r *http.Request) {
		w.Write(initial)
	})
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		mux.ServeHTTP(w, r)
	}))
	defer server.Close()
	store := &packageStore{baseURL: server.URL, dir: t.TempDir(), client: server.Client()}
	children := processes{workerID: "worker-a", instances: make(map[string]*process), ctx: context.Background(), packages: store}
	t.Cleanup(children.stop)
	first := api.Assignment{ID: "instance-a", Service: "demo", Package: id, Command: "./runtime/runner", Args: []string{"-test.run=^TestWorkloadProcess$", "--", "ready"}}
	second := first
	second.ID = "instance-b"
	assignments := []api.Assignment{first, second}
	children.apply(assignments)
	if children.status()[0].Status != "preparing" {
		t.Fatal("package launch did not report preparation")
	}
	waitFor(t, func() bool {
		children.apply(assignments)
		statuses := children.status()
		return statuses[0].Status == "running" && statuses[1].Status == "running"
	})
	before := children.status()
	firstDir := children.instances[first.ID].directory
	secondDir := children.instances[second.ID].directory
	if firstDir == secondDir || firstDir == "" || secondDir == "" {
		t.Fatalf("instances share their files: %q, %q", firstDir, secondDir)
	}
	for i, directory := range []string{firstDir, secondDir} {
		waitFor(t, func() bool {
			data, _ := os.ReadFile(filepath.Join(directory, "ready"))
			return string(data) == fmt.Sprintf("%d\nworker-a\ndemo\n%s\n\n", before[i].PID, assignments[i].ID)
		})
	}
	err = os.WriteFile(filepath.Join(firstDir, "initial.txt"), []byte("changed"), 0600)
	if err != nil {
		t.Fatal(err)
	}
	peerFile, err := os.ReadFile(filepath.Join(secondDir, "initial.txt"))
	if err != nil || string(peerFile) != "original" {
		t.Fatalf("one instance changed another's files: %q, %v", peerFile, err)
	}
	err = syscall.Kill(before[0].PID, syscall.SIGKILL)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return children.status()[0].Status == "failed" })
	children.apply(assignments)
	after := children.status()
	if after[0].PID == before[0].PID || after[0].Restarts != 1 || after[1].PID != before[1].PID {
		t.Fatalf("package recovery affected the wrong process: %+v", after)
	}
	if children.instances[first.ID].directory != firstDir || downloads.Load() != 3 {
		t.Fatalf("restart prepared the package again: directory=%q downloads=%d", children.instances[first.ID].directory, downloads.Load())
	}
	changed, err := os.ReadFile(filepath.Join(firstDir, "initial.txt"))
	if err != nil || string(changed) != "changed" {
		t.Fatalf("process restart replaced working files: %q, %v", changed, err)
	}
	children.apply([]api.Assignment{second})
	_, err = os.Stat(firstDir)
	if !os.IsNotExist(err) || children.status()[0].PID != before[1].PID {
		t.Fatalf("deleting one instance did not clean only its directory: %v", err)
	}
	children.apply(nil)
	_, err = os.Stat(secondDir)
	if !os.IsNotExist(err) {
		t.Fatalf("deleting the service left its working directory: %v", err)
	}
	_, err = os.Stat(filepath.Join(store.dir, "packages", id))
	if err != nil {
		t.Fatalf("deleting an instance removed the reusable package: %v", err)
	}
}

func TestPackageDownloadKeepsHeartbeatsAndCancelsOnDeletion(t *testing.T) {
	script := []byte("#!/bin/sh\nexit 0\n")
	mux := http.NewServeMux()
	id := serveManifest(t, mux, api.PackageEntry{Path: "run", Executable: true, SHA256: packageID(script)})
	assignment := api.Assignment{ID: "instance-a", Service: "demo", Package: id, Command: "./run"}
	var desired atomic.Bool
	desired.Store(true)
	started := make(chan struct{}, 1)
	canceled := make(chan struct{}, 1)
	reports := make(chan []api.InstanceStatus, 128)
	mux.HandleFunc("POST /workers", func(w http.ResponseWriter, r *http.Request) {
		respond(w, http.StatusCreated, api.Worker{SessionID: "session-a"})
	})
	mux.HandleFunc("POST /workers/{id}/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		var request api.HeartbeatRequest
		err := json.NewDecoder(r.Body).Decode(&request)
		if err != nil {
			t.Errorf("decode heartbeat: %v", err)
		}
		response := api.HeartbeatResponse{Assignments: []api.Assignment{}}
		if desired.Load() {
			response.Assignments = append(response.Assignments, assignment)
		}
		respond(w, http.StatusOK, response)
		select {
		case reports <- request.Instances:
		default:
		}
	})
	mux.HandleFunc("GET /packages/{id}/files/run", func(w http.ResponseWriter, r *http.Request) {
		w.Write(script[:len(script)/2])
		w.(http.Flusher).Flush()
		started <- struct{}{}
		<-r.Context().Done()
		canceled <- struct{}{}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	config := testConfig(server.URL)
	config.DataDir = t.TempDir()
	config.HeartbeatInterval = 10 * time.Millisecond
	config.RequestTimeout = 200 * time.Millisecond
	cancel, done := startWorker(t, config)
	defer func() {
		cancel()
		awaitWorker(t, done)
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("package download did not start")
	}
	for preparing := 0; preparing < 30; {
		select {
		case report := <-reports:
			if len(report) == 1 {
				if report[0].Status != "preparing" || report[0].PID != 0 {
					t.Fatalf("incomplete package started: %+v", report)
				}
				preparing++
			}
		case <-time.After(time.Second):
			t.Fatal("package download blocked heartbeats")
		}
	}
	desired.Store(false)
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("deleting the service did not cancel its download")
	}
	waitFor(t, func() bool {
		entries, _ := os.ReadDir(filepath.Join(config.DataDir, "packages"))
		return len(entries) == 0
	})
}

func TestPackagePreparationRejectsInvalidManifest(t *testing.T) {
	for _, path := range []string{"../escaped", "/escaped"} {
		t.Run(path, func(t *testing.T) {
			manifest, err := json.Marshal([]api.PackageEntry{{Path: path, Directory: true}})
			if err != nil {
				t.Fatal(err)
			}
			testInvalidPackage(t, manifest, packageID(manifest), "unsupported package path")
		})
	}
	t.Run("wrong checksum", func(t *testing.T) {
		testInvalidPackage(t, []byte("[]"), strings.Repeat("0", sha256.Size*2), "checksum")
	})
}

func TestRemovingReadyPackageNeverLaunchesIt(t *testing.T) {
	script := []byte("#!/bin/sh\nexit 0\n")
	mux := http.NewServeMux()
	id := serveManifest(t, mux, api.PackageEntry{Path: "run", Executable: true, SHA256: packageID(script)})
	mux.HandleFunc("GET /packages/{id}/files/run", func(w http.ResponseWriter, r *http.Request) {
		w.Write(script)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	store := &packageStore{baseURL: server.URL, dir: t.TempDir(), client: server.Client()}
	children := processes{instances: make(map[string]*process), ctx: context.Background(), packages: store}
	t.Cleanup(children.stop)
	children.apply([]api.Assignment{{ID: "instance-a", Package: id, Command: "./run"}})
	waitFor(t, func() bool {
		entries, _ := os.ReadDir(filepath.Join(store.dir, "instances"))
		if len(entries) == 0 {
			return false
		}
		_, err := os.Stat(filepath.Join(store.dir, "instances", entries[0].Name(), "run"))
		return err == nil
	})
	children.apply(nil)
	children.stop()
	entries, err := os.ReadDir(filepath.Join(store.dir, "instances"))
	if err != nil || len(entries) != 0 || len(children.status()) != 0 {
		t.Fatalf("deleted preparation left a process or working directory: %v, %v", entries, err)
	}
}

func testInvalidPackage(t *testing.T, manifest []byte, id, message string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(manifest)
	}))
	defer server.Close()
	store := &packageStore{baseURL: server.URL, dir: t.TempDir(), client: server.Client()}
	children := processes{instances: make(map[string]*process), ctx: context.Background(), packages: store}
	t.Cleanup(children.stop)
	assignment := api.Assignment{ID: "instance-a", Package: id, Command: "/bin/true"}
	children.apply([]api.Assignment{assignment})
	waitFor(t, func() bool {
		children.apply([]api.Assignment{assignment})
		return children.status()[0].Status == "failed"
	})
	status := children.status()[0]
	if status.PID != 0 || !strings.Contains(status.Error, message) {
		t.Fatalf("invalid package was accepted: %+v", status)
	}
	entries, err := os.ReadDir(filepath.Join(store.dir, "packages"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("invalid package left files in the package cache: %v, %v", entries, err)
	}
}

func serveManifest(t *testing.T, mux *http.ServeMux, entries ...api.PackageEntry) string {
	t.Helper()
	manifest, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	id := packageID(manifest)
	mux.HandleFunc("GET /packages/"+id, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(manifest)
	})
	return id
}

func packageID(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}
