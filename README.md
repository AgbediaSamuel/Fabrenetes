# Fabrenetes

Fabrenetes runs applications across multiple machines and lets you see where they are running. It can also start an application again when it crashes. It was inspired by Azure Service Fabric and Kubernetes.

This is an ongoing project for Minerva University's Distributed Systems Tutorial, Fall 2026.

[Read the project write-up](https://agbediasamuel.github.io/Fabrenetes/)

## How it works

A service describes an application and how many copies to run. The coordinator decides where each copy goes, starting with the workers that have the fewest assignments. A worker is the program on each computer that starts applications and reports how they're doing.

You can upload files with `--package` or a saved container image with `--image`. Containers run on Linux workers with Podman. With `--stateful`, an application gets a [dictionary](examples/dictionary) that Fabrenetes copies across three workers.

## Try it locally

On macOS or Linux, you'll need Git, Go 1.24 or newer and Node.js for the [clock application](demo/clock). Build Fabrenetes once.

```sh
git clone https://github.com/AgbediaSamuel/Fabrenetes.git
cd Fabrenetes
go build ./cmd/fabrenetes
```

Open three terminals in the `Fabrenetes` folder. Each uses the `./fabrenetes` program you just built.

**Terminal 1** — Start the coordinator. It listens at `http://127.0.0.1:8080` by default.

```sh
./fabrenetes coordinator
```

**Terminal 2** — Start a worker on the same computer.

```sh
./fabrenetes worker --id local
```

**Terminal 3** — Upload the clock and see where it runs.

```sh
./fabrenetes create --name clock --package ./demo/clock --port 9001 ./clock
./fabrenetes services
```

Once the clock shows `running`, ask for the time.

```sh
curl http://127.0.0.1:8080/apps/clock/time
```

The response includes the worker, instance ID and process ID. Open the [dashboard](http://127.0.0.1:8080/), click **Stop instance** and wait for the restart count to increase. Run the same request again to see the new process ID.

When you're done, run `./fabrenetes delete clock`, then press Ctrl-C in the worker and coordinator terminals.

### Run a worker on another computer

Build Fabrenetes as above and install Node.js on both computers. Use a trusted network since anyone who can reach the coordinator can start applications. On the first computer, start the coordinator as shown below and run `./fabrenetes worker --id local` in another terminal.

```sh
./fabrenetes coordinator --listen 0.0.0.0:8080
```

On the second computer, replace `192.168.1.10` with the first computer's IP address.

```sh
./fabrenetes worker --id remote --coordinator http://192.168.1.10:8080
```

On the first computer, wait until `./fabrenetes workers` shows both workers as `ready`, then create two copies of the clock.

```sh
./fabrenetes create --name clock --replicas 2 --package ./demo/clock --port 9001 ./clock
./fabrenetes services
```

Both workers download the clock from the coordinator. Once both copies are running, run this command a few times on the first computer. The coordinator sends requests to each copy in turn, so the worker ID alternates between `local` and `remote`.

```sh
curl http://127.0.0.1:8080/apps/clock/time
```

You can also use another port on the same computer. Start the coordinator with `--listen 127.0.0.1:8081` and pass `--coordinator http://127.0.0.1:8081` to the worker and CLI commands. Setting `coordinator_url` to that URL saves repeating the flag.

## CLI and API

The CLI and dashboard use the same HTTP API.

| CLI command | API request | What it does |
| --- | --- | --- |
| `./fabrenetes workers` | `GET /workers` | Lists workers, IP addresses and status. |
| `./fabrenetes create` | `POST /services` | Creates a service. |
| `./fabrenetes services` | `GET /services` | Shows where each copy runs, its port, process ID, status and restart count. |
| `./fabrenetes delete <name>` | `DELETE /services/{name}` | Removes the service and stops its copies. |

## Where to look

- [cmd/fabrenetes](cmd/fabrenetes) handles the CLI commands.
- [internal/api](internal/api) defines the messages the coordinator and workers exchange.
- [internal/coordinator](internal/coordinator) assigns work, routes requests and serves the [dashboard](internal/coordinator/dashboard).
- [internal/worker](internal/worker) downloads files, starts applications and restarts crashed copies.
- [collections](collections) is the Go client for the dictionary. [internal/state](internal/state) handles partitioning and replication.
- [examples/echo](examples/echo) shows which worker answered a request. [examples/dictionary](examples/dictionary) shows how an application saves and retrieves JSON.
- [demo](demo) contains the clock and [quorum.py](demo/quorum.py), an optional script that stops and restarts worker agents to test the dictionary on three dedicated VMs.
- [deploy](deploy) contains the Linux service file for running a worker in the background.

## Tests

Run the tests from the repository root.

```sh
go test -race ./...
go vet ./...
```

The [clock test](internal/worker/failover_test.go) shows what happens when a worker loses contact. The [dictionary test](internal/state/combined_crisis_test.go) checks which writes survive a crash and a network failure.

## Current limits

If a worker misses five seconds of heartbeats, the coordinator can start a replacement for a stateless application. The old copy may still be running. When the worker reconnects, it stops any copy missing from the coordinator's assignment list.

A dictionary stays on the same three workers and needs two to agree on changes. There's one coordinator. If it goes down, running applications can still answer directly on their worker ports. The dashboard and shared service addresses return when the coordinator restarts with its saved data and workers reconnect.
