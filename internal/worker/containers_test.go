package worker

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"fabrenetes/internal/api"
)

func TestContainerUsesImagePortAndRestarts(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("podman_test_dir", dir)
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	const fakePodman = `#!/bin/sh
set -eu
cd "$podman_test_dir"
case "$1" in
  pull) cat image-id ;;
  create) printf '%s\n' "$@" > create-args; echo "$$" ;;
  start) touch "$2" ;;
  inspect) echo "$4" ;;
  wait) while test -f "$2"; do sleep 0.01; done; echo 137 ;;
  kill) rm "$2" ;;
  rm) rm -f "$4" ;;
  *) exit 1 ;;
esac
`
	err := os.WriteFile(filepath.Join(dir, "podman"), []byte(fakePodman), 0700)
	if err != nil {
		t.Fatal(err)
	}
	image := strings.Repeat("a", 64)
	err = os.WriteFile(filepath.Join(dir, "image-id"), []byte(image), 0600)
	if err != nil {
		t.Fatal(err)
	}
	id := packageID([]byte("manifest"))
	cache := filepath.Join(dir, "packages", id)
	err = os.MkdirAll(cache, 0700)
	if err != nil {
		t.Fatal(err)
	}
	err = os.WriteFile(filepath.Join(cache, "clock.tar"), []byte("image"), 0600)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	assignment := api.Assignment{ID: "copy", Service: "clock", Port: port, Image: id, State: &api.StateGroup{ID: "clock-state"}}
	children := processes{
		ctx: context.Background(), workerID: "worker", packages: &packageStore{dir: dir},
		instances: make(map[string]*process), ownerLabel: "fabrenetes.owner=test", stateURL: "http://127.0.0.1:9101",
	}
	t.Cleanup(children.stop)
	children.apply([]api.Assignment{assignment})
	waitFor(t, func() bool {
		children.apply([]api.Assignment{assignment})
		return children.status()[0].Status == "running"
	})
	first := children.status()[0]
	data, err := os.ReadFile(filepath.Join(dir, "create-args"))
	if err != nil {
		t.Fatal(err)
	}
	args := string(data)
	for _, want := range []string{image, fmt.Sprintf("%d:%d", first.Port, port), fmt.Sprintf("service_port=%d", port), "state_url=http://10.0.2.2:9101/state/clock-state", "worker_id=worker", "service_name=clock", "instance_id=copy"} {
		if !strings.Contains(args, "\n"+want+"\n") {
			t.Fatalf("missing container argument %q in %s", want, args)
		}
	}
	if first.Port <= port || !strings.HasSuffix(args, image+"\n") || strings.Contains(args, "--entrypoint") {
		t.Fatalf("unexpected published port or image command: %+v, %s", first, args)
	}
	assignment.StopID = "stop"
	children.apply([]api.Assignment{assignment})
	waitFor(t, func() bool { return children.status()[0].Status == "failed" })
	children.apply([]api.Assignment{assignment})
	next := children.status()[0]
	if next.Status != "running" || next.Restarts != 1 || next.PID == first.PID {
		t.Fatalf("container was not replaced: %+v", next)
	}
	children.apply(nil)
	_, err = os.Stat(filepath.Join(dir, fmt.Sprint(next.PID)))
	if !os.IsNotExist(err) || len(children.status()) > 0 {
		t.Fatalf("deleted service kept its container: %v", err)
	}
}

func TestConcurrentImageImportsKeepTheirIDs(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("podman_test_dir", dir)
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	const pull = `#!/bin/sh
set -eu
cd "$podman_test_dir"
mkdir importing
trap 'rmdir importing' EXIT
sleep 0.05
archive=${3#docker-archive:}
cat "$archive" >> imports
cat "$archive"
`
	err := os.WriteFile(filepath.Join(dir, "podman"), []byte(pull), 0700)
	if err != nil {
		t.Fatal(err)
	}
	store := &packageStore{dir: dir}
	first, second := strings.Repeat("1", 64), strings.Repeat("2", 64)
	for _, id := range []string{first, second} {
		cache := filepath.Join(dir, "packages", id)
		err = os.MkdirAll(cache, 0700)
		if err != nil {
			t.Fatal(err)
		}
		err = os.WriteFile(filepath.Join(cache, "clock.tar"), []byte(id+"\n"), 0600)
		if err != nil {
			t.Fatal(err)
		}
	}
	var imports sync.WaitGroup
	for _, id := range []string{first, second, first} {
		imports.Add(1)
		go func() {
			defer imports.Done()
			got, err := store.loadImage(context.Background(), id)
			if err != nil || got != id {
				t.Errorf("import %s: got %q, %v", id, got, err)
			}
		}()
	}
	imports.Wait()
	data, err := os.ReadFile(filepath.Join(dir, "imports"))
	if err != nil || strings.Count(string(data), first) != 1 || strings.Count(string(data), second) != 1 {
		t.Fatalf("unexpected image imports: %s, %v", data, err)
	}
}
