package coordinator

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"fabrenetes/internal/api"
)

func TestPackageAssignment(t *testing.T) {
	server := New(5 * time.Second)
	err := server.ConfigurePackages(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Handler()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, packageForm(t,
		uploadPart{"executable", "runtime/node", "runtime"},
		uploadPart{"file", "server.js", "console.log('clock')"},
	))
	if response.Code != http.StatusCreated {
		t.Fatalf("upload: %d %s", response.Code, response.Body.String())
	}
	var uploaded api.Package
	err = json.Unmarshal(response.Body.Bytes(), &uploaded)
	if err != nil {
		t.Fatal(err)
	}
	worker := registerWorker(t, handler, "worker-a")
	response = sendJSON(t, handler, http.MethodPost, "/services", api.ServiceSpec{Name: "uppercase", Package: strings.ToUpper(uploaded.ID), Command: "./app", Replicas: 1})
	if response.Code != http.StatusBadRequest {
		t.Fatalf("non-canonical package ID accepted: %d", response.Code)
	}
	service := createService(t, handler, api.ServiceSpec{
		Name: "clock", Package: uploaded.ID, Command: "./runtime/node", Args: []string{"server.js"}, Replicas: 1,
	})
	assignment := heartbeatWorker(t, handler, worker, nil).Assignments[0]
	if assignment.Package != uploaded.ID || assignment.Command != "./runtime/node" || len(assignment.Args) != 1 || assignment.Args[0] != "server.js" {
		t.Fatalf("package launch details not assigned: %+v", assignment)
	}
	heartbeatWorker(t, handler, worker, []api.InstanceStatus{{ID: service.Instances[0].ID, Status: "preparing"}})
	if listServices(t, handler)[0].Instances[0].Status != "preparing" {
		t.Fatal("package preparation status was not stored")
	}
	response = sendJSON(t, handler, http.MethodPost, "/workers/worker-a/heartbeat", api.HeartbeatRequest{
		SessionID: worker.SessionID, Instances: []api.InstanceStatus{{ID: service.Instances[0].ID, Status: "preparing", PID: 42}},
	})
	if response.Code != http.StatusBadRequest {
		t.Fatalf("preparing instance with PID accepted: %d", response.Code)
	}
}

func TestPackageErrorsDoNotCreateServicesOrPartialFiles(t *testing.T) {
	directory := t.TempDir()
	server := New(5 * time.Second)
	err := server.ConfigurePackages(directory)
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Handler()
	for _, mediaType := range []string{"", "application/octet-stream", "multipart/form-data; boundary=incomplete"} {
		response := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/packages", strings.NewReader("incomplete upload"))
		request.Header.Set("Content-Type", mediaType)
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("invalid upload: %d %s", response.Code, response.Body.String())
		}
	}
	files, err := os.ReadDir(directory)
	if err != nil || len(files) != 0 {
		t.Fatalf("invalid upload left files behind: %v %v", files, err)
	}
	for _, id := range []string{"invalid", strings.Repeat("0", sha256.Size*2)} {
		response := sendJSON(t, handler, http.MethodPost, "/services", api.ServiceSpec{Name: "missing", Package: id, Command: "./app", Replicas: 1})
		if response.Code != http.StatusBadRequest || len(listServices(t, handler)) != 0 {
			t.Fatalf("missing package created service: %d %s", response.Code, response.Body.String())
		}
		response = sendRequest(handler, http.MethodGet, "/packages/"+id, "")
		if response.Code != http.StatusNotFound {
			t.Fatalf("missing download: %d", response.Code)
		}
	}
}

type uploadPart struct {
	kind, path, body string
}

func packageForm(t *testing.T, parts ...uploadPart) *http.Request {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for _, part := range parts {
		file, err := writer.CreateFormFile(part.kind, url.PathEscape(part.path))
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.WriteString(file, part.body)
		if err != nil {
			t.Fatal(err)
		}
	}
	err := writer.Close()
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/packages", &body)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	return request
}

func TestRawFilesArePublishedTogether(t *testing.T) {
	server := New(5 * time.Second)
	directory := t.TempDir()
	err := server.ConfigurePackages(directory)
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Handler()
	file := uploadPart{"file", "public/site #1/index.html", "<h1>clock</h1>"}
	folder := uploadPart{"directory", "public", ""}
	empty := uploadPart{"directory", "work", ""}
	executable := uploadPart{"executable", "runtime/node", "runtime"}
	var id string
	for _, parts := range [][]uploadPart{{file, folder, empty, executable}, {executable, empty, folder, file}} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, packageForm(t, parts...))
		if response.Code != http.StatusCreated {
			t.Fatalf("upload: %d %s", response.Code, response.Body.String())
		}
		var uploaded api.Package
		err = json.Unmarshal(response.Body.Bytes(), &uploaded)
		if err != nil || uploaded.ID == "" || (id != "" && id != uploaded.ID) {
			t.Fatalf("identical uploads returned different IDs: %s, %+v, %v", id, uploaded, err)
		}
		id = uploaded.ID
	}
	files, err := os.ReadDir(directory)
	if err != nil || len(files) != 1 || files[0].Name() != id {
		t.Fatalf("unexpected files after repeated upload: %v %v", files, err)
	}
	response := sendRequest(handler, http.MethodGet, "/packages/"+id, "")
	digest := sha256.Sum256(response.Body.Bytes())
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json" || hex.EncodeToString(digest[:]) != id {
		t.Fatalf("manifest: %d %s", response.Code, response.Body.String())
	}
	fileHash := sha256.Sum256([]byte(file.body))
	runtimeHash := sha256.Sum256([]byte(executable.body))
	want := []api.PackageEntry{
		{Path: folder.path, Directory: true}, {Path: file.path, SHA256: hex.EncodeToString(fileHash[:])},
		{Path: executable.path, Executable: true, SHA256: hex.EncodeToString(runtimeHash[:])},
		{Path: empty.path, Directory: true},
	}
	var entries []api.PackageEntry
	err = json.Unmarshal(response.Body.Bytes(), &entries)
	if err != nil || !reflect.DeepEqual(entries, want) {
		t.Fatalf("manifest entries: %+v, err %v", entries, err)
	}
	restarted := New(5 * time.Second)
	err = restarted.ConfigurePackages(directory)
	if err != nil {
		t.Fatal(err)
	}
	handler = restarted.Handler()
	for _, part := range []uploadPart{file, executable} {
		segments := strings.Split(part.path, "/")
		for i, segment := range segments {
			segments[i] = url.PathEscape(segment)
		}
		response = sendRequest(handler, http.MethodGet, "/packages/"+id+"/files/"+strings.Join(segments, "/"), "")
		if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/octet-stream" || response.Body.String() != part.body {
			t.Fatalf("raw download of %s: %d %q", part.path, response.Code, response.Body.String())
		}
	}
	createService(t, handler, api.ServiceSpec{Name: "clock", Replicas: 1, Package: id, Command: "./runtime/node"})
}

func TestRawUploadRejectsInvalidFileSets(t *testing.T) {
	server := New(5 * time.Second)
	directory := t.TempDir()
	err := server.ConfigurePackages(directory)
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Handler()
	for _, parts := range [][]uploadPart{
		{}, {{"file", "../file", "data"}}, {{"file", "/file", "data"}}, {{"directory", "dir", "not empty"}},
		{{"file", "app", "first"}, {"file", "app", "second"}},
		{{"file", "app/main", "nested"}, {"file", "app", "file"}},
		{{"file", "app", "file"}, {"file", "app/main", "nested"}},
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, packageForm(t, parts...))
		if response.Code != http.StatusBadRequest {
			t.Fatalf("invalid files %+v: %d %s", parts, response.Code, response.Body.String())
		}
	}
	files, err := os.ReadDir(directory)
	if err != nil || len(files) != 0 {
		t.Fatalf("invalid upload left files: %+v, %v", files, err)
	}
}
