package worker

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"fabrenetes/internal/api"
	"fabrenetes/internal/coordinator"
)

func TestNativeProcessesStopWhenWorkerIsKilled(t *testing.T) {
	endpoint := os.Getenv("crash_test_coordinator")
	if endpoint != "" {
		config := testConfig(endpoint)
		config.DataDir = os.Getenv("crash_test_directory")
		err := Run(context.Background(), config)
		if err != nil {
			t.Fatal(err)
		}
		return
	}
	server := httptest.NewServer(coordinator.New(time.Second).Handler())
	defer server.Close()
	config := testConfig(server.URL)
	config.DataDir = t.TempDir()
	ready := filepath.Join(config.DataDir, "application-pid")
	service := api.ServiceSpec{
		Name: "native", Replicas: 1, Command: "/bin/sh",
		Args: []string{"-c", `sleep 30 & echo "$$" > "$1"; wait`, "native", ready},
	}
	stateRequest(t, http.MethodPost, server.URL+"/services", service, http.StatusCreated, nil)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	agent := exec.Command(os.Args[0], "-test.run=^TestNativeProcessesStopWhenWorkerIsKilled$")
	agent.Env = append(os.Environ(), "crash_test_coordinator="+server.URL, "crash_test_directory="+config.DataDir)
	agent.Stdout = writer
	agent.Stderr = os.Stderr
	err = agent.Start()
	writer.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if agent.ProcessState == nil {
			agent.Process.Kill()
			agent.Wait()
		}
	}()
	var original int
	waitForState(t, "the worker to report the application's own PID", func() bool {
		instance := stateService(t, server.URL).Instances[0]
		data, _ := os.ReadFile(ready)
		original = instance.PID
		return original > 0 && string(data) == fmt.Sprintln(original)
	})
	err = agent.Process.Kill()
	if err != nil {
		t.Fatal(err)
	}
	err = agent.Wait()
	if err == nil || agent.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("expected the agent to die from SIGKILL, got %v", err)
	}
	// The application and its sleep child both hold this pipe open until they exit.
	err = reader.SetReadDeadline(time.Now().Add(3 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(io.Discard, reader)
	if err != nil {
		t.Fatalf("native processes survived the worker: %v", err)
	}
	cancel, done := startWorker(t, config)
	defer func() {
		cancel()
		err := awaitWorker(t, done)
		if err != nil {
			t.Error(err)
		}
	}()
	waitForState(t, "the restarted worker to run the service", func() bool {
		instance := stateService(t, server.URL).Instances[0]
		data, _ := os.ReadFile(ready)
		return instance.PID > 0 && instance.PID != original && string(data) == fmt.Sprintln(instance.PID)
	})
}

func TestNativeProcessExitStopsDescendants(t *testing.T) {
	assignment := testAssignment(t)
	t.Setenv("test_listen", "1")
	ready := assignment.Args[len(assignment.Args)-1]
	assignment.Args = append([]string{"-c", `"$@" & wait`, "native", assignment.Command}, assignment.Args...)
	assignment.Command = "/bin/sh"
	assignment.Port = 9001
	children := processes{instances: make(map[string]*process)}
	t.Cleanup(children.stop)
	children.apply([]api.Assignment{assignment})
	waitFor(t, func() bool {
		_, err := os.Stat(ready)
		return err == nil
	})
	application := children.status()[0]
	err := syscall.Kill(application.PID, syscall.SIGKILL)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return children.status()[0].Status == "failed" })
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(application.Port))
	waitForState(t, "the descendant to release its port after the application exits", func() bool {
		listener, err := net.Listen("tcp4", address)
		if err != nil {
			return false
		}
		listener.Close()
		return true
	})
}
