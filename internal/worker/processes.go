package worker

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"sync"
	"syscall"

	"fabrenetes/internal/api"
)

type process struct {
	assignment api.Assignment
	killGroup  func() error
	done       chan error
	status     api.InstanceStatus
	restart    bool
	directory  string
	image      string
	container  string
	preparing  <-chan preparation
	cancel     context.CancelFunc
}

type processes struct {
	workerID     string
	instances    map[string]*process
	ctx          context.Context
	packages     *packageStore
	preparations sync.WaitGroup
	stateURL     string
	ownerLabel   string
}

func (p *processes) status() []api.InstanceStatus {
	statuses := make([]api.InstanceStatus, 0, len(p.instances))
	for _, child := range p.instances {
		if child.done != nil {
			select {
			case err := <-child.done:
				child.done = nil
				child.status.PID = 0
				child.status.Status = "failed"
				child.status.Error = "process exited"
				if err != nil {
					child.status.Error = err.Error()
				}
				child.restart = true
			default:
			}
		}
		statuses = append(statuses, child.status)
	}
	sort.Slice(statuses, func(i, j int) bool { return statuses[i].ID < statuses[j].ID })
	return statuses
}

func (p *processes) apply(assignments []api.Assignment) {
	desired := make(map[string]bool, len(assignments))
	for _, assignment := range assignments {
		desired[assignment.ID] = true
	}
	for id, child := range p.instances {
		if desired[id] {
			continue
		}
		err := child.remove()
		if err != nil {
			fmt.Printf("Could not remove instance %s: %v\n", id, err)
			continue
		}
		delete(p.instances, id)
	}
	for _, assignment := range assignments {
		child := p.instances[assignment.ID]
		if child == nil {
			child = &process{
				assignment: assignment,
				status:     api.InstanceStatus{ID: assignment.ID},
			}
			p.instances[assignment.ID] = child
			if assignment.Package == "" && assignment.Image == "" {
				p.start(child)
			} else {
				p.prepare(child)
			}
			continue
		}
		if child.preparing != nil {
			select {
			case result := <-child.preparing:
				child.preparing = nil
				child.cancel()
				child.cancel = nil
				if result.err != nil {
					child.status.Status = "failed"
					child.status.Error = result.err.Error()
					if retryableDownload(result.err) {
						p.prepare(child)
					}
				} else {
					child.directory = result.directory
					child.image = result.image
					p.start(child)
				}
			default:
			}
		}
		if assignment.StopID != child.assignment.StopID {
			if child.done != nil {
				err := child.kill()
				if err != nil && err != syscall.ESRCH {
					fmt.Printf("Could not stop %s instance %s: %v\n", assignment.Service, assignment.ID, err)
					continue
				}
			}
			child.assignment.StopID = assignment.StopID
		}
		if child.restart {
			err := child.stop()
			if err != nil {
				child.status.Error = err.Error()
				continue
			}
			child.status.Restarts++
			p.start(child)
		}
	}
}

func (p *processes) stop() {
	for _, child := range p.instances {
		err := child.remove()
		if err != nil {
			fmt.Printf("Could not stop %s: %v\n", child.assignment.ID, err)
		}
	}
	p.preparations.Wait()
}

func (p *processes) prepare(child *process) {
	ctx, cancel := context.WithCancel(p.ctx)
	child.cancel = cancel
	result := make(chan preparation)
	child.preparing = result
	child.status.Status = "preparing"
	id := child.assignment.Package
	image := child.assignment.Image
	p.preparations.Add(1)
	go func() {
		defer p.preparations.Done()
		var prepared preparation
		if image != "" {
			prepared.image, prepared.err = p.packages.loadImage(ctx, image)
		} else {
			prepared.directory, prepared.err = p.packages.prepare(ctx, id)
		}
		select {
		case result <- prepared:
		case <-ctx.Done():
			if prepared.directory != "" {
				os.RemoveAll(prepared.directory)
			}
		}
	}()
}

func (p *processes) start(child *process) {
	child.restart = false
	child.status.PID = 0
	child.status.Status = "failed"
	child.status.Error = ""
	if child.assignment.State != nil && p.stateURL == "" {
		child.status.Error = "worker has no collections endpoint"
		return
	}
	port, err := p.availablePort(child)
	child.status.Port = 0
	if err != nil {
		child.status.Error = err.Error()
		fmt.Printf("Could not start %s: %v\n", child.assignment.Service, err)
		return
	}
	env := []string{
		"worker_id=" + p.workerID,
		"service_name=" + child.assignment.Service,
		"instance_id=" + child.assignment.ID,
	}
	if child.image != "" {
		err = p.startContainer(child, port, env)
	} else {
		if child.assignment.State != nil {
			env = append(env, "state_url="+p.stateURL+"/state/"+child.assignment.State.ID)
		}
		if port > 0 {
			env = append(env, fmt.Sprintf("service_port=%d", port))
		}
		err = child.startProcess(env)
	}
	if err != nil {
		child.status.Error = err.Error()
		fmt.Printf("Could not start %s: %v\n", child.assignment.Service, err)
		return
	}
	child.status.Port = port
	child.status.Status = "running"
	fmt.Printf("Started %s as process %d\n", child.assignment.Service, child.status.PID)
}

func (p *process) startProcess(env []string) error {
	reader, lifetime, err := os.Pipe()
	if err != nil {
		return err
	}
	// Closing the last writer, including on worker death, stops this native process group.
	guard := exec.Command("/bin/sh", "-c", "trap '' HUP INT TERM; read -r ignored; kill -KILL 0")
	guard.Stdin = reader
	guard.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	err = guard.Start()
	reader.Close()
	if err != nil {
		lifetime.Close()
		return err
	}

	killGroup := sync.OnceValue(func() error {
		err := syscall.Kill(-guard.Process.Pid, syscall.SIGKILL)
		lifetime.Close()
		guard.Wait()
		return err
	})
	command := exec.Command(p.assignment.Command, p.assignment.Args...)
	command.Dir = p.directory
	command.Env = append(os.Environ(), env...)
	command.Stdout = os.Stdout
	command.Stderr = os.Stderr
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: guard.Process.Pid}
	err = command.Start()
	if err != nil {
		killGroup()
		return err
	}
	p.killGroup = killGroup
	p.status.PID = command.Process.Pid
	done := make(chan error, 1)
	p.done = done
	go func() {
		err := command.Wait()
		killGroup()
		done <- err
	}()
	return nil
}

func (p *process) kill() error {
	if p.container != "" {
		_, err := podman(context.Background(), "kill", p.container)
		return err
	}
	return p.killGroup()
}

func (p *process) stop() error {
	if p.container != "" {
		_, err := podman(context.Background(), "rm", "--force", "--ignore", p.container)
		if err != nil {
			return err
		}
		p.container = ""
	} else if p.killGroup != nil {
		p.killGroup()
		p.killGroup = nil
	}
	if p.done != nil {
		<-p.done
		p.done = nil
	}
	return nil
}

func (p *process) remove() error {
	if p.cancel != nil {
		p.cancel()
		p.cancel = nil
		p.preparing = nil
	}
	err := p.stop()
	if err != nil {
		return err
	}
	if p.directory != "" {
		os.RemoveAll(p.directory)
		p.directory = ""
	}
	return nil
}
