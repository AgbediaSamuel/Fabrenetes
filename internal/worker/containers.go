package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

func podman(ctx context.Context, args ...string) (string, error) {
	command := exec.CommandContext(ctx, "podman", args...)
	data, err := command.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			message := strings.TrimSpace(string(exit.Stderr))
			if message != "" {
				return "", fmt.Errorf("podman %s: %s", args[0], message)
			}
		}
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

func previousContainers(ctx context.Context, label string) ([]string, bool) {
	if runtime.GOOS != "linux" {
		return nil, false
	}
	_, err := exec.LookPath("podman")
	if err != nil {
		return nil, false
	}
	ids, err := podman(ctx, "ps", "--all", "--quiet", "--no-trunc", "--filter", "label="+label)
	if err != nil {
		fmt.Printf("Podman unavailable: %v\n", err)
		return nil, false
	}
	return strings.Fields(ids), true
}

func (s *packageStore) loadImage(ctx context.Context, id string) (string, error) {
	directory, err := s.fetch(ctx, id)
	if err != nil {
		return "", err
	}
	files, err := os.ReadDir(directory)
	if err != nil {
		return "", err
	}
	if len(files) != 1 || !files[0].Type().IsRegular() {
		return "", errors.New("expected one saved image file")
	}
	s.imageMu.Lock()
	defer s.imageMu.Unlock()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	image := s.images[id]
	if image != "" {
		return image, nil
	}
	archive := filepath.Join(directory, files[0].Name())
	var failures []error
	for _, format := range []string{"docker-archive:", "oci-archive:"} {
		output, err := podman(ctx, "pull", "--quiet", format+archive)
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if err != nil {
			failures = append(failures, err)
			continue
		}
		for _, ref := range strings.Fields(output) {
			ref = strings.TrimPrefix(ref, "sha256:")
			if image != "" && image != ref {
				return "", errors.New("upload an archive containing a single image")
			}
			image = ref
		}
		digest, err := hex.DecodeString(image)
		if err != nil || len(digest) != sha256.Size {
			return "", errors.New("Podman returned no valid image ID")
		}
		if s.images == nil {
			s.images = make(map[string]string)
		}
		s.images[id] = image
		return image, nil
	}
	return "", fmt.Errorf("load image: %w", errors.Join(failures...))
}

func (p *processes) startContainer(child *process, port int, env []string) error {
	assignment := child.assignment
	args := []string{"create", "--pull=never", "--label", p.ownerLabel}
	if assignment.State != nil {
		endpoint, err := url.Parse(p.stateURL)
		if err != nil {
			return err
		}
		host := endpoint.Hostname()
		if host == "localhost" || net.ParseIP(host).IsLoopback() {
			args = append(args, "--network", "slirp4netns:allow_host_loopback=true,cidr=10.0.2.0/24")
			endpoint.Host = net.JoinHostPort("10.0.2.2", endpoint.Port())
		}
		env = append(env, "state_url="+endpoint.String()+"/state/"+assignment.State.ID)
	}
	if port > 0 {
		args = append(args, "--publish", fmt.Sprintf("%d:%d", port, assignment.Port))
		env = append(env, fmt.Sprintf("service_port=%d", assignment.Port))
	}
	for _, variable := range env {
		args = append(args, "--env", variable)
	}
	if assignment.Command != "" {
		args = append(args, "--entrypoint", assignment.Command)
	}
	args = append(args, child.image)
	args = append(args, assignment.Args...)
	id, err := podman(p.ctx, args...)
	if err != nil {
		return err
	}
	child.container = id
	_, err = podman(p.ctx, "start", id)
	if err != nil {
		return errors.Join(err, child.stop())
	}
	output, err := podman(p.ctx, "inspect", "--format", "{{.State.Pid}}", id)
	if err != nil {
		return errors.Join(err, child.stop())
	}
	pid, err := strconv.Atoi(output)
	if err != nil {
		return errors.Join(err, child.stop())
	}
	if pid == 0 {
		child.restart = true
		return errors.New("container exited during startup")
	}
	child.status.PID = pid
	done := make(chan error, 1)
	child.done = done
	go func() {
		code, err := podman(p.ctx, "wait", id)
		if err == nil && code != "0" {
			err = fmt.Errorf("container exited with status %s", code)
		}
		done <- err
	}()
	return nil
}
