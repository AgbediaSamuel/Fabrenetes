"""Exercise a deployed Fabrenetes example dictionary by stopping its worker agents."""

import argparse
import json
import os
import signal
import sys
import time
import uuid
from contextlib import contextmanager
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


def run(name, timeout):
    coordinator = os.environ.get("coordinator_url", "http://127.0.0.1:8080").rstrip("/")

    def request(path, method="GET", value=None):
        body = json.dumps(value).encode() if value is not None else None
        req = Request(coordinator + path, data=body, method=method)
        if body is not None:
            req.add_header("Content-Type", "application/json")
        with urlopen(req, timeout=timeout) as response:
            if method == "PUT" and response.status != 204:
                raise RuntimeError(f"Dictionary PUT returned unexpected HTTP {response.status}")
            data = response.read()
            return json.loads(data) if data else None

    def services():
        return {s["name"]: s for s in request("/services")["services"]}

    current = services()
    service = current.get(name, {})
    if not service.get("stateful") or service.get("partitions") != 1:
        raise ValueError(f"{name} must be a deployed single-partition dictionary")
    group = service["state"]
    members = {member["id"] for member in group["members"]}
    ready = {w["id"] for w in request("/workers")["workers"] if w["status"] == "ready" and w["can_start"]}
    if len(members) != 3 or not members <= ready:
        raise ValueError("All three workers must be running and configured with --worker-vms")
    for other in current.values():
        if other["name"] != name and any(i["worker_id"] in members for i in other["instances"]):
            raise ValueError(f"These workers also run {other['name']}. Use dedicated demo workers.")

    def wait_for(live):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            state = services().get(name, {})
            if (state.get("state") or {}).get("id") != group["id"]:
                raise RuntimeError(f"{name} was deleted or replaced during the demo")
            running = {i["worker_id"] for i in state["instances"] if i["status"] == "running"}
            for partition in state.get("partition_status", []):
                leader = partition.get("leader_id")
                if running == live:
                    if len(live) == 1 and partition["status"] == "unavailable":
                        return
                    if len(live) > 1 and leader in live and partition["status"] == "available":
                        return leader
            time.sleep(0.25)
        raise TimeoutError(f"Timed out waiting for the dictionary with {sorted(live)} running")

    @contextmanager
    def stopped(worker):
        path = "/workers/" + quote(worker, safe="")
        try:
            print(f"Stopping {worker}", flush=True)
            request(path + "/stop", "POST")
            yield
        finally:
            print(f"Starting {worker}", flush=True)
            request(path + "/start", "POST")

    key = "quorum-" + uuid.uuid4().hex
    url = service["endpoint"] + "value?"
    message = url + urlencode({"key": key})
    leader = wait_for(members)
    request(message, "PUT", "first")
    print(f"With all three workers online, the dictionary confirmed {key} = first. Leader is {leader}.", flush=True)
    with stopped(leader):
        pair = members - {leader}
        new_leader = wait_for(pair)
        request(message, "PUT", "second")
        print(f"Two workers confirmed {key} = second. Leader is {new_leader}.", flush=True)
        with stopped(new_leader):
            remaining = pair - {new_leader}
            wait_for(remaining)
            try:
                request(url + urlencode({"key": key + "-probe"}), "PUT", "alone")
            except HTTPError as error:
                with error:
                    if error.code != 503 or error.headers.get("Fabrenetes-Worker") not in remaining:
                        raise
                print("One worker returned HTTP 503 for the probe write.", flush=True)
            else:
                raise RuntimeError("One worker acknowledged a write without a majority")
        wait_for(pair)
        if request(message) != "second":
            raise RuntimeError(f"The last confirmed value for {key} was lost")
        print(f"Quorum restored. Read {key} = second through {service['endpoint']}.", flush=True)
    wait_for(members)
    print("All three workers are running again.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("service", help="name of the example dictionary on dedicated demo workers")
    parser.add_argument("--timeout", type=float, default=30, help="seconds to wait per step (default 30)")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    signal.signal(signal.SIGHUP, signal.default_int_handler)
    try:
        run(args.service, args.timeout)
    except KeyboardInterrupt:
        sys.exit("Demo interrupted.")
    except (OSError, ValueError, RuntimeError) as error:
        sys.exit(str(error))
