"""Destructive tests ONLY against an isolated disposable Compose project."""
import concurrent.futures
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8080")
KEY = os.environ["TASKFORGE_API_KEY"]
PROJECT = os.environ.get("COMPOSE_PROJECT_NAME", "")
if not PROJECT.startswith("taskforge-test-"):
    raise SystemExit("Use an isolated COMPOSE_PROJECT_NAME beginning taskforge-test-")

def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True, timeout=180)

def request(path, payload=None, key=None):
    headers = {"Authorization": "Bearer " + KEY}
    if key:
        headers["Idempotency-Key"] = key
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode()
    try:
        with urllib.request.urlopen(urllib.request.Request(BASE + path, data=data, headers=headers), timeout=8) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        return exc.code, json.load(exc)

def until(fn, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = fn()
            if last:
                return last
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(.25)
    raise AssertionError(f"condition not met within {timeout}s; last={last!r}")

def submit(kind, payload, attempts=3, timeout=30, key=None):
    code, job = request("/jobs", {"type": kind, "payload": payload,
                                 "max_attempts": attempts, "timeout_seconds": timeout}, key)
    assert code in (200, 202), (code, job)
    return job["id"]

def status(job_id, target):
    code, job = request("/jobs/" + job_id)
    return job if code == 200 and job["status"] == target else None

def wait_job(job_id, target, attempts):
    job = until(lambda: status(job_id, target))
    assert job["attempts"] == attempts, job
    print(f"PASS {target} after {attempts} attempt(s)", flush=True)
    return job

def main():
    until(lambda: request("/health/ready")[0] == 200)
    # Concurrent submissions, including same key with conflicting inputs.
    key = str(uuid.uuid4())
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(lambda _: submit("generate_report", {"report_name":"duplicate"}, key=key), range(16)))
    assert len(set(ids)) == 1, ids
    wait_job(ids[0], "completed", 1)
    code, _ = request("/jobs", {"type":"generate_report","payload":{"report_name":"different"}}, key)
    assert code == 409
    print("PASS concurrent idempotency and conflict", flush=True)

    # API can start while Redis is stopped, then deliver accepted submissions.
    compose("stop", "redis")
    try:
        compose("restart", "api")
        until(lambda: request("/health/ready")[0] == 200)
        assert request("/health")[1]["status"] == "degraded"
        queued = submit("generate_report", {"report_name":"outage"})
        assert status(queued, "queued")
    finally:
        compose("start", "redis")
    wait_job(queued, "completed", 1)

    # Retry and terminal failure.
    wait_job(submit("flaky_task", {"failures_before_success":2}), "completed", 3)
    failed = submit("flaky_task", {"failures_before_success":10}, attempts=2)
    wait_job(failed, "failed", 2)
    def dead_letter():
        result = subprocess.check_output(["docker","compose","exec","-T","redis","redis-cli","--raw","XRANGE","taskforge:dead-letter","-","+"], text=True, timeout=10)
        return failed in result.splitlines()
    until(dead_letter)
    print("PASS dead-letter publication", flush=True)

    # Hard kill a worker with an active job; restart and recover the pending entry.
    slow = submit("slow_task", {"duration_ms":20000}, timeout=60)
    until(lambda: status(slow, "running"))
    compose("kill", "-s", "SIGKILL", "worker")
    compose("up", "-d", "--no-deps", "worker")
    wait_job(slow, "completed", 2)

    # Graceful stop should finish an already accepted short execution.
    draining = submit("slow_task", {"duration_ms":4000}, timeout=30)
    until(lambda: status(draining, "running"))
    compose("stop", "worker")
    wait_job(draining, "completed", 1)
    compose("start", "worker")
    print("PASS system reliability suite", flush=True)

if __name__ == "__main__":
    main()
