import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

binary = str(Path(sys.argv[1]).resolve())
key = "only-for-local-integration-tests"
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
address = f"127.0.0.1:{port}"
base = f"http://{address}"


def request(method, path, body="", headers=None, auth=True):
    fields = {"Content-Type": "text/plain; charset=utf-8"}
    if auth:
        fields["X-API-Key"] = key
    fields.update(headers or {})
    data = body.encode() if method == "POST" else None
    req = Request(base + path, data=data, headers=fields, method=method)
    try:
        response = urlopen(req, timeout=5)
    except HTTPError as error:
        response = error
    with response:
        return response.code, response.read().decode()


def expect(code, method, path, body="", headers=None, auth=True):
    actual, text = request(method, path, body, headers, auth)
    assert actual == code, (actual, text)
    return text


def start_server(env):
    process = subprocess.Popen([binary, "server"], env=env, stdout=subprocess.DEVNULL)
    for _ in range(100):
        try:
            expect(200, "GET", "/health", auth=False)
            return process
        except (URLError, OSError):
            if process.poll() is not None:
                raise AssertionError("Server exited")
            time.sleep(.05)
    process.terminate()
    raise AssertionError("Server did not start")


def stop(process):
    if process.poll() is None:
        process.terminate()
    process.wait(timeout=5)


with tempfile.TemporaryDirectory() as directory:
    env = dict(os.environ, JOB_BUS_API_KEY=key, JOB_BUS_DB=str(Path(directory) / "queue.db"),
               JOB_BUS_BIND=address, JOB_BUS_LEASE_SECONDS="2")
    server = start_server(env)
    workers = []
    try:
        expect(401, "POST", "/jobs/echo", "no", auth=False)
        expect(400, "POST", "/jobs/sum", "1", {"X-Max-Attempts": "0"})
        expect(400, "POST", "/jobs/echo", "a" * 61441)
        expect(404, "GET", "/jobs/99999")

        abandoned = expect(201, "POST", "/jobs/echo", "recover").strip()
        first = expect(200, "POST", "/jobs/claim").split("\n", 3)
        assert first[0] == abandoned
        expect(204, "POST", "/jobs/claim")
        time.sleep(2.2)
        second = expect(200, "POST", "/jobs/claim").split("\n", 3)
        assert second[0] == abandoned and first[1] != second[1]
        expect(409, "POST", f"/jobs/{abandoned}/complete", "old", {"X-Claim-Token": first[1]})
        expect(200, "POST", f"/jobs/{abandoned}/complete", "recovered", {"X-Claim-Token": second[1]})

        jobs = []
        for n in range(6):
            job = expect(201, "POST", "/jobs/sum", f"{n} 2").strip()
            jobs.append((job, str(n + 2)))
        multiline = "Zażółć gęślą jaźń\nsecond line\n"
        echo = expect(201, "POST", "/jobs/echo", multiline).strip()
        jobs.append((echo, multiline))
        large = "x" * 61440
        large_id = expect(201, "POST", "/jobs/echo", large).strip()
        jobs.append((large_id, large))
        failed = expect(201, "POST", "/jobs/unsupported", "", {"X-Max-Attempts": "2"}).strip()
        for _ in range(2):
            workers.append(subprocess.Popen([binary, "worker", address], env=env, stdout=subprocess.DEVNULL))
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            statuses = [expect(200, "GET", f"/jobs/{job}") for job, _ in jobs]
            failure = expect(200, "GET", f"/jobs/{failed}")
            if all("status: succeeded\n" in text for text in statuses) and "status: failed\n" in failure:
                break
            time.sleep(.1)
        else:
            raise AssertionError("Jobs did not complete")
        for status, (_, expected) in zip(statuses, jobs):
            assert status.split("result:\n", 1)[1] == expected
            assert "attempts: 1/3\n" in status
            assert "token:" not in status
        assert "attempts: 2/2\n" in failure

        for worker in workers:
            stop(worker)
        workers.clear()
        stop(server)
        server = start_server(env)
        assert "status: succeeded\n" in expect(200, "GET", f"/jobs/{echo}")
        assert "recovered" in expect(200, "GET", f"/jobs/{abandoned}")

        raw = (f"POST /jobs/echo HTTP/1.1\r\nHost: {address}\r\nX-API-Key: {key}\r\n"
               "Content-Length: 3\r\n\r\nabc").encode()
        with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
            for part in [raw[:8], raw[8:30], raw[30:-2], raw[-2:]]:
                sock.sendall(part)
            assert b"201 Created" in sock.recv(1024)
        for headers in [
            "Content-Length: 0\r\nContent-Length: 1",
            "Transfer-Encoding: chunked",
            "Content-Length: 65537",
        ]:
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                sock.sendall(f"POST /jobs/echo HTTP/1.1\r\n{headers}\r\n\r\n".encode())
                assert b"400 Bad Request" in sock.recv(1024)
        print("PASS: auth, two workers, sum/Unicode/multiline/60KiB echo, retries, leases, stale tokens, restart, HTTP framing")
    finally:
        for worker in workers:
            stop(worker)
        stop(server)
