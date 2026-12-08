package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"fabrenetes/internal/api"
	"fabrenetes/internal/coordinator"
)

func TestCreateUploadsPackageAndKeepsLaunchArguments(t *testing.T) {
	cluster := coordinator.New(5 * time.Second)
	err := cluster.ConfigurePackages(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(cluster.Handler())
	defer server.Close()
	t.Setenv("coordinator_url", server.URL)
	folder := t.TempDir()
	err = os.Mkdir(filepath.Join(folder, "runtime"), 0700)
	if err != nil {
		t.Fatal(err)
	}
	err = os.WriteFile(filepath.Join(folder, "runtime", "node"), []byte("executable contents"), 0700)
	if err != nil {
		t.Fatal(err)
	}
	err = os.Mkdir(filepath.Join(folder, "empty"), 0700)
	if err != nil {
		t.Fatal(err)
	}
	scriptName := "horloge #1 %é.js"
	script := filepath.Join(t.TempDir(), scriptName)
	err = os.WriteFile(script, []byte("console.log('clock')"), 0600)
	if err != nil {
		t.Fatal(err)
	}
	err = run(context.Background(), []string{"create", "--name", "clock", "--package", folder, "--package", script, "--replicas", "2", "./runtime/node", scriptName, "argument with spaces"})
	if err != nil {
		t.Fatal(err)
	}
	var response api.ServicesResponse
	err = coordinatorRequest(context.Background(), http.MethodGet, server.URL, "services", nil, &response)
	if err != nil {
		t.Fatal(err)
	}
	service := response.Services[0]
	if service.Package == "" || service.Command != "./runtime/node" || service.Replicas != 2 || len(service.Args) != 2 || service.Args[0] != scriptName || service.Args[1] != "argument with spaces" {
		t.Fatalf("unexpected package service: %+v", service)
	}
	download, err := http.Get(server.URL + "/packages/" + service.Package)
	if err != nil {
		t.Fatal(err)
	}
	defer download.Body.Close()
	var entries []api.PackageEntry
	err = json.NewDecoder(download.Body).Decode(&entries)
	if err != nil {
		t.Fatal(err)
	}
	files := make(map[string]api.PackageEntry)
	for _, entry := range entries {
		files[entry.Path] = entry
	}
	if !files["empty"].Directory || !files["runtime/node"].Executable || files[scriptName].Executable {
		t.Fatalf("unexpected upload entries: %+v", entries)
	}
	file, err := http.Get(server.URL + "/packages/" + service.Package + "/files/" + url.PathEscape(scriptName))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Body.Close()
	data, err := io.ReadAll(file.Body)
	if err != nil || string(data) != "console.log('clock')" {
		t.Fatalf("uploaded script: %s, error: %v", data, err)
	}
}

func TestCreateFromImage(t *testing.T) {
	cluster := coordinator.New(5 * time.Second)
	err := cluster.ConfigurePackages(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(cluster.Handler())
	defer server.Close()
	t.Setenv("coordinator_url", server.URL)
	image := filepath.Join(t.TempDir(), "clock.tar")
	err = os.WriteFile(image, []byte("saved image"), 0600)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		command []string
	}{
		{"image-default", nil},
		{"override", []string{"/bin/clock", "--utc"}},
	} {
		args := append([]string{"create", "--name", test.name, "--image", image}, test.command...)
		err = run(context.Background(), args)
		if err != nil {
			t.Fatal(err)
		}
	}
	var result api.ServicesResponse
	err = coordinatorRequest(context.Background(), http.MethodGet, server.URL, "services", nil, &result)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Services) != 2 {
		t.Fatalf("unexpected services: %+v", result.Services)
	}
	for _, service := range result.Services {
		if service.Package != "" || service.Image == "" {
			t.Fatalf("image upload was not attached to %s", service.Name)
		}
		if service.Name == "image-default" && (service.Command != "" || len(service.Args) != 0) {
			t.Fatalf("unexpected command: %s %v", service.Command, service.Args)
		}
		if service.Name == "override" && (service.Command != "/bin/clock" || !slices.Equal(service.Args, []string{"--utc"})) {
			t.Fatalf("lost command override: %s %v", service.Command, service.Args)
		}
	}
	for _, test := range []struct {
		flags []string
		want  string
	}{
		{[]string{"--image", filepath.Dir(image)}, "single image archive file"},
		{[]string{"--image", image, "--package", image}, "either --image or --package"},
	} {
		err = run(context.Background(), append([]string{"create", "--name", "bad"}, test.flags...))
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Fatalf("create %v: got %v, want %q", test.flags, err, test.want)
		}
	}
}
