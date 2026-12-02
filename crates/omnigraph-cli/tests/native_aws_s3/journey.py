"""Real Omnigraph process lifecycle for a single native S3 qualification prefix."""

from contextlib import ExitStack
import http.client
import ipaddress
import json
from pathlib import Path
import secrets
import signal
import subprocess
import tempfile
import time

from gate import Gate


FIXTURE = Path(__file__).resolve().parent / "fixture"
START_TIMEOUT = 120


def ulid():
    number = (int(time.time() * 1000) << 80) | secrets.randbits(80)
    alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
    return "".join(alphabet[(number >> shift) & 31] for shift in range(125, -1, -5))


class Server:
    def __init__(self, command, env, directory, owner, token, contract):
        self.token = token
        self.contract = contract
        self.address = None
        self.stdout = directory / (owner + ".stdout")
        self.stderr = directory / (owner + ".stderr")
        with self.stdout.open("xb") as out, self.stderr.open("xb") as err:
            self.process = subprocess.Popen(command, env=env, stdout=out, stderr=err)

    def logs(self):
        return self.stdout.read_text(errors="replace") + "\n" + self.stderr.read_text(errors="replace")

    def _listener(self):
        for line in self.stdout.read_text(errors="replace").splitlines():
            if line.startswith("OMNIGRAPH_LISTEN_ADDR="):
                host, port = line.split("=", 1)[1].rsplit(":", 1)
                if not ipaddress.ip_address(host).is_loopback:
                    raise ValueError("qualification server bound outside loopback")
                return host, int(port)
        return None

    def ready(self):
        deadline = time.monotonic() + START_TIMEOUT
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"server exited before readiness: {self.logs()}")
            self.address = self._listener()
            if self.address:
                status, body = self._request("GET", "/readyz", None, timeout=5)
                if status == 200 and body.get("loading_graph_count") == 0:
                    if body["ready_graph_count"] != 1:
                        raise AssertionError(f"seed graph is not ready: {body}")
                    return body
            time.sleep(0.1)
        raise TimeoutError(f"server did not become ready: {self.logs()}")

    def _request(self, method, path, body, timeout):
        if not self.address:
            raise RuntimeError("server has no ready listener")
        host, port = self.address
        conn = http.client.HTTPConnection(host, port, timeout=timeout)
        header, value = self.contract
        headers = {header: value, "authorization": "Bearer " + self.token}
        if body is not None:
            headers["content-type"] = "application/json"
        try:
            conn.request(method, path, json.dumps(body).encode() if body is not None else None, headers)
            response = conn.getresponse()
            data = response.read(2 * 1024 * 1024 + 1)
            if len(data) > 2 * 1024 * 1024:
                raise ValueError("oversized qualification HTTP response")
            return response.status, json.loads(data)
        finally:
            conn.close()

    def request(self, method, path, body=None):
        status, result = self._request(method, path, body, timeout=START_TIMEOUT)
        if not 200 <= status < 300:
            raise AssertionError(f"{method} {path} returned {status}: {result}")
        return result

    def kill(self):
        if self.process.poll() is not None:
            raise AssertionError(f"server exited before SIGKILL: {self.logs()}")
        self.process.kill()
        status = self.process.wait(timeout=15)
        assert status == -signal.SIGKILL, status

    def stop(self):
        self.process.terminate()
        code = self.process.wait(timeout=45)
        if code != 0:
            raise AssertionError(f"graceful shutdown exited {code}: {self.logs()}")
        return self.logs()

    def refused(self, code=None):
        status = self.process.wait(timeout=START_TIMEOUT)
        logs = self.logs()
        if status <= 0 or self._listener() is not None or (code and code not in logs):
            raise AssertionError(f"expected startup refusal {code!r}, exit {status}: {logs}")
        return logs

    def reap(self):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=15)


class Journey:
    def __init__(self, aws, name, cli, server, contract, deployments):
        self.aws = aws
        self.prefix = aws.trial(name)
        self.root = f"s3://{aws.bucket}/{self.prefix}"
        self.cli_binary = cli
        self.server_binary = server
        self.contract = contract
        self.deployments = deployments
        self.token = secrets.token_urlsafe(32)
        self.owners = {}
        self.stack = ExitStack()

    def __enter__(self):
        try:
            self.directory = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
            result = self._direct("apply", "--config", str(FIXTURE))
            assert result["status"] == "complete" and result["result"]["converged"], result
            self.seed_stamp = self.read_control("state.json")["admission_stamp"]
            return self
        except BaseException:
            self.stack.close()
            raise

    def __exit__(self, *exc):
        return self.stack.__exit__(*exc)

    def _direct(self, *args, nonconverged_id=None):
        env = self.aws.env("admin")
        env["OMNIGRAPH_HOME"] = str(self.directory / "operator")
        actor = ["--as", "qualifier"] if args[0] == "apply" else []
        result = subprocess.run(
            [self.cli_binary, "--target", self.root, *actor, "cluster", *args, "--json"],
            env=env, capture_output=True, text=True, timeout=START_TIMEOUT,
        )
        if nonconverged_id is not None and result.returncode > 0 and "deployment has not fully converged" in result.stderr:
            receipt = json.loads(result.stdout)
            assert receipt["status"] == "complete"
            assert receipt["result"]["id"] == nonconverged_id and receipt["result"]["converged"] is False
            return receipt
        if result.returncode:
            raise RuntimeError(f"cluster {args[0]} failed: {result.stderr}")
        return json.loads(result.stdout)

    def read_control(self, name):
        return self.aws.get_json(f"{self.prefix}/__cluster/{name}")

    def gate(self, owner):
        if owner not in self.owners:
            self.owners[owner] = self.stack.enter_context(Gate(self.aws.bucket, self.aws.region, self.prefix))
        return self.owners[owner]

    def start(self, owner, role="serve", recorded=True):
        gate = self.gate(owner)
        env = self.aws.env(role)
        # Qualify renewal and takeover with the lease the candidate ships.
        env.pop("OMNIGRAPH_CLUSTER_LEASE_SECONDS", None)
        env.update(gate.env())
        env.update({
            "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON": json.dumps({"qualifier": self.token}),
            "OMNIGRAPH_OPERATION_ROUTES": str(recorded).lower(),
            "OMNIGRAPH_HOME": str(self.directory / "operator"),
            "NO_COLOR": "1",
            "RUST_LOG": "info",
        })
        server = Server([self.server_binary, "--cluster", self.root, "--bind", "127.0.0.1:0"],
                        env, self.directory, owner, self.token, self.contract)
        self.stack.callback(server.reap)
        return server

    def deploy_body(self, server):
        status = server.request("GET", "/cluster/deployments")["status"]
        did = f"{status['ledger_id']}:{status['next_sequence']}:{ulid()}"
        deployment = self.deployments[self.root]
        assert deployment["canonical_root"] == self.root
        return {"deployment_id": did, "deployment": deployment}

    def unlock_quiescent(self, lock_id):
        lock = self.read_control("lock.json")
        assert lock["lock_id"] == lock_id and not lock.get("release_id")
        result = self._direct("force-unlock", lock_id)
        assert result["unlocked"], result

    def reconcile(self, deployment_id, lock_id):
        # The caller reaped both servers and settled the captured PUT before this.
        if lock_id is not None:
            self.unlock_quiescent(lock_id)
        return self._direct("apply", "--deployment-id", deployment_id, "--writers-stopped",
                            nonconverged_id=deployment_id)
