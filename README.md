# Fabrenetes

Fabrenetes runs applications across multiple machines and lets you see where they are running. It can also start an application again when it crashes. It was inspired by Azure Service Fabric and Kubernetes.

This is an ongoing project for Minerva University's Distributed Systems Tutorial, Fall 2026.

## How it works

A service describes the process or container to run and how many copies it needs. The coordinator chooses workers for those copies. Worker agents start the applications on their machines and report their status.

New copies go to the available worker with the fewest assigned copies. If the service requests a port, the worker picks an available one for each copy.

By default, workers send a heartbeat about once a second. After five seconds without one, the coordinator can assign a stateless replacement to another worker with a new instance ID. If only the connection broke, the original process can still be running. The next successful heartbeat reply tells the returning worker **every instance it should run**. The worker compares that list with its local instances and stops any whose IDs are missing. That's how two requested clocks can briefly become three and then return to two.

If the agent itself dies, its native applications and children in their process groups stop. On macOS and Linux a small `/bin/sh` process waits on a pipe from the agent and stops the group when that pipe closes. The dashboard shows the application's own PID.

Stateful services also get a dictionary that Fabrenetes stores on three different workers. Applications use it through an HTTP API or the Go client in [collections/](collections/).

For HTTP services, `/apps/<name>/` forwards each request to a running copy in turn using the worker's IP and reported port. If that request fails, the caller receives the error.

## Try it locally

You need Go 1.24 or newer and Node.js for the clock example. To get the code and install the command:

```sh
git clone https://github.com/AgbediaSamuel/Fabrenetes.git
cd Fabrenetes
GOBIN="$HOME/.local/bin" go install ./cmd/fabrenetes
```

Add this line to your shell's startup file, such as `~/.zshrc` for zsh, then open new terminals:

```sh
export PATH="$HOME/.local/bin:$PATH"
```

`PATH` tells your shell where to find commands. You can now call `fabrenetes` from any directory.

Open three terminals on your computer. Use the repository root in the third terminal so you can upload the clock.

The coordinator listens at `http://127.0.0.1:8080` by default. The worker and terminal commands connect there automatically, so this example needs no extra configuration.

Terminal 1 — coordinator:

```sh
fabrenetes coordinator
```

Terminal 2 — worker:

```sh
fabrenetes worker --id local
```

Terminal 3 — create and inspect an application:

```sh
fabrenetes create --name clock --package ./demo/clock --port 9001 ./clock
fabrenetes services
```

Once the clock shows `running`, ask for the time through the service address. The response includes the worker and process ID.

```sh
curl http://127.0.0.1:8080/apps/clock/time
```

Open the [dashboard](http://127.0.0.1:8080/) and click **Stop instance**. Wait for the restart count to increase, then ask for the time again. The service address stays the same and the process ID changes. To reach a copy directly, use the worker IP and port shown in the dashboard.

When finished, remove the application, then use Ctrl-C in the worker and coordinator terminals:

```sh
fabrenetes delete clock
```

To use a different port on the same computer, start `fabrenetes coordinator --listen 127.0.0.1:8081` and run `export coordinator_url=http://127.0.0.1:8081` in the worker and CLI terminals. You can also use an address on another machine or pass `--coordinator <url>` to a single command.

## Upload an application

Pass a file or folder directly to `--package`. For example, if your `clock-app` folder contains `runtime/node` and `server.js`, run:

```sh
fabrenetes create --name clock --package ./clock-app --port 9001 --replicas 2 ./runtime/node server.js
```

Use `--package` once per file or folder. A file keeps its name and a folder contributes its contents. Include any runtime missing from the workers and build executables for their operating system and processor.

The CLI preserves executable permissions. In the dashboard, choose files or a folder and enter the same command. List any other programs the app needs to start under **Additional executables**.

Each worker downloads the files from the coordinator and starts each copy in its own directory. If a download is interrupted, the worker tries again on a later heartbeat while the copy is still assigned to it. An application restart on the same running agent reuses its directory. A replacement on another worker starts with fresh files from the package.

## Run a container

Build an image for your Linux workers and save it to a file. For example, from the repository root you can build the clock image and run two copies:

```sh
podman build -t clock ./demo
podman save -o /tmp/clock.tar clock
fabrenetes create --name clock-container --image /tmp/clock.tar --port 9001 --replicas 2
```

You can also upload an image saved with `docker save`. In the dashboard, choose **Container** and select the file. Fabrenetes uses the command in the image unless you enter another one. For an HTTP app, enter the port it listens on inside the container. Each worker publishes that port on an available port of its own.

With two Linux workers running Podman, call `curl http://127.0.0.1:8080/apps/clock-container/time` a few times and watch the worker ID change.

Use `--stateful` to give a container service its own dictionary. This needs three workers with Podman and collections enabled. Install `slirp4netns` alongside Podman when the containers connect to a worker's dictionary through its loopback address.

## A service with stored data

The first collection is a dictionary with `Get`, `Put`, and `Delete`. It stores JSON values under string keys. Each service has its own dictionary, copied across three workers. Each partition has a leader that orders its changes, and a write returns success after at least two workers have recorded it on disk. Reads also go through that leader and confirm it can still reach a majority.

To try it on your computer, keep the coordinator running and start three workers in separate terminals:

```sh
fabrenetes worker --id state-one --state-listen 127.0.0.1:9101
fabrenetes worker --id state-two --state-listen 127.0.0.1:9102
fabrenetes worker --id state-three --state-listen 127.0.0.1:9103
```

From the repository root, build the [dictionary application](examples/dictionary/main.go) and create a service:

```sh
go build -o /tmp/fabrenetes-dictionary ./examples/dictionary
fabrenetes create --name notes --stateful --partitioning hash --partitions 2 --port 9001 /tmp/fabrenetes-dictionary
fabrenetes services
```

`--stateful` selects three copies automatically. All three workers must be registered before creating the service. Use the service's address to store and read a value:

```sh
curl -X PUT -H 'Content-Type: application/json' -d '"hello"' 'http://127.0.0.1:8080/apps/notes/value?key=message'
curl 'http://127.0.0.1:8080/apps/notes/value?key=message'
```

The default is one partition. With `--partitioning hash --partitions <count>`, each key hashes to a fixed partition. Each partition has its own log and leader on the same three workers. The choice stays fixed after creation.

Try reading through a different copy's port or restarting an application. Its data stays in the dictionary. To bring back a stopped dictionary member, use the same worker ID, state address and data directory. Running the workers on separate machines lets the dictionary survive losing a whole machine.

Fabrenetes passes each application a local `state_url`. The Go client reads it with `collections.New("")`; other languages can use `GET`, `PUT`, and `DELETE` at `${state_url}/values?key=...`. `PUT` takes a JSON body, `GET` returns that JSON or 404 for a missing key, and `DELETE` removes the key. Operations affect one key at a time; there are no transactions yet. A failed or timed-out write may still have committed, so the client does not automatically retry it.

In VMs, use each worker’s reachable IP, for example `--state-listen 0.0.0.0:9101 --state-address 192.168.2.9:9101`. The corresponding environment variables are `state_listen` and `state_address`.

The coordinator saves service definitions. Workers keep dictionary data separately from application files. Both accept `--data-dir` and default to the OS application configuration directory. Deleting a service leaves its dictionary files on disk. A new service with the same name gets a fresh dictionary.

## CLI and API

The `coordinator` and `worker` commands run those programs. Other commands call the coordinator's HTTP API:

| CLI command | API request | What it does |
| --- | --- | --- |
| `fabrenetes workers` | `GET /workers` | Lists workers, their IP addresses, and status. |
| `fabrenetes create` | `POST /services` | Creates a service from a process command or a container image and a number of copies. |
| `fabrenetes services` | `GET /services` | Shows each copy's placement, port, process ID, status, restart count, and service address. |
| `fabrenetes delete <name>` | `DELETE /services/{name}` | Removes a service and tells its workers to stop its applications. |

Workers register at `POST /workers` and send updates to `POST /workers/{id}/heartbeat`. The reply tells them what to run. The dashboard shares this API; see [server.go](internal/coordinator/server.go).

The CLI and dashboard send files to `POST /packages` as multipart form data. Workers get the file list from `GET /packages/{id}` and each file from `GET /packages/{id}/files/{path}`.

Requests to `/apps/{name}/...` are forwarded to that application's matching path. For example, `/apps/notes/value?key=message` reaches `/value?key=message`. Responses include `Fabrenetes-Worker` and `Fabrenetes-Instance` headers so you can see which copy handled a request.

## Where to look

The dashboard shows applications by worker and lets you create or delete services, including stateful services with single or hash partitioning. Its stored-data view shows each partition's last reported leader, worker roles, and availability. Service links use the stable address. **Start worker** and **Stop worker** also control agents in configured Linux VMs while leaving the VMs running.

The [clock application](demo/clock) can be used to demo Fabrenetes. Its `GET /time` response includes UTC time, the worker and service, and the instance and process IDs. Use the worker's IP and displayed port to check which copy responds.

To follow the code, start here:

1. [cmd/fabrenetes/main.go](cmd/fabrenetes/main.go) handles commands; [services.go](cmd/fabrenetes/services.go) sends service requests.
2. [internal/api/api.go](internal/api/api.go) defines the messages they send.
3. [internal/coordinator/server.go](internal/coordinator/server.go) receives requests; [services.go](internal/coordinator/services.go) chooses where applications run; [routing.go](internal/coordinator/routing.go) balances application requests. [vms.go](internal/coordinator/vms.go) handles VM commands.
4. [internal/worker/worker.go](internal/worker/worker.go) receives assignments; [packages.go](internal/worker/packages.go) downloads application files; [processes.go](internal/worker/processes.go) starts and restarts them; [ports.go](internal/worker/ports.go) chooses ports.
5. [collections/dictionary.go](collections/dictionary.go) is the application client; [internal/state/](internal/state/) stores and replicates dictionaries; [internal/coordinator/state.go](internal/coordinator/state.go) saves service definitions and chooses stateful workers.

The other folders are:

- [internal/coordinator/dashboard/](internal/coordinator/dashboard/): the web dashboard.
- [demo/](demo/): a clock application that can be used to demo Fabrenetes.
- [examples/](examples/): sample echo and dictionary applications.
- [deploy/](deploy/): the Linux setup file for running a worker in the background.

## Checks

Run these from the repository root:

```sh
go test -race ./...
go vet ./...
```

To see how Fabrenetes handles an unreachable worker, run:

```sh
go test ./internal/worker -run '^TestClockFailoverAfterHeartbeatLoss$' -count=1 -v
```

This runs the clock with three local worker agents and blocks one agent's heartbeats while its application stays alive. It checks which workers answer after replacement, then reconnects the original worker and checks that its old process stops. The clock test needs Node.js. The separate `TestPartitionedServiceWorkflow` test takes the coordinator offline, writes through a worker directly and checks the data through the original service address after restart.

### Test the dictionary under failure

To combine a process crash, a network partition and dropped and delayed client messages in one run:

```sh
go test ./internal/state -run '^TestDictionaryCombinedCrisis$' -count=1 -v -args -crisis-seed=17 -crisis-clients=12
```

The test kills the elected dictionary leader and cuts the connection between the two surviving replicas. While clients keep writing, some requests are dropped before delivery and others are delayed. Both survivors must refuse reads and writes without a majority. Once the link is restored, the test overwrites a value, deletes another and restarts the killed member from its disk. It compares all three dictionaries locally and checks every acknowledged client write. Writes without a success response have an unknown outcome.

Run the crisis test locally with three dictionary replicas and clients writing throughout the run:

```sh
go test ./internal/state -run '^TestDictionaryCrisis$' -count=1 -v -args -crisis-seed=42 -crisis-rounds=3 -crisis-clients=12
```

Each round cuts one replica off from its peers and checks that the connected pair can still write. It then stops one member of the pair and checks that neither remaining replica can confirm a write alone. The test reconnects the pair, restarts the third replica from disk, and checks every confirmed client write against the local data on all three replicas. A write that timed out may still have committed.

The output shows which workers were affected and how long it took to confirm a write after connectivity changed. Change the client count to increase the load. The seed controls the client values and how the test picks workers. Elections run on real clocks, so the leader and exact timing can vary between runs with the same seed. Add `| tee crisis.txt` to keep a run.

For a demo on three dedicated VMs, deploy the [example dictionary](examples/dictionary/) with a single partition and configure the coordinator to control those workers with `--worker-vms`. Then run:

```sh
python3 demo/quorum.py notes
```

Replace `notes` with the service name. The script uses the same stop and start actions as the dashboard. It stops the leader, writes through the surviving pair, stops another worker, and checks that the remaining worker returns HTTP 503. It brings the agents back and reads the last confirmed value through the service URL.

## Current limits

**Coordinator failure.** There is one coordinator. While it is down, already-running applications can still answer at their worker addresses, and dictionary members can still communicate. The dashboard, service addresses and new placements are unavailable. Restart the coordinator with the same data directory and address to load its service definitions and let the workers report back. There is no standby coordinator.

**Stateful placement.** A dictionary stays on its original three workers. Two must be available and able to communicate to confirm a read or write. A returning member catches up from the replicated log or a snapshot. Permanent loss of two members requires a recovery plan outside Fabrenetes. Changing group membership, moving partitions between groups and multi-key transactions are future work. Replication uses [HashiCorp Raft](https://github.com/hashicorp/raft).
