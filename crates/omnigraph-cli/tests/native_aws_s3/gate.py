"""Loopback timing gate for one test server's signed requests to one AWS prefix."""

from __future__ import annotations

from dataclasses import dataclass, replace
from http.client import HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import ssl
import threading
from urllib.parse import parse_qs, unquote, urlsplit
import xml.etree.ElementTree as ET


# The qualification uses a tiny graph. Bound waits and buffering independently
# of the server: after it dies the gate still owns the pending request.
WAIT = 180
MAX_BODY = 16 * 1024 * 1024
MAX_EVENTS = 20000
HOP_HEADERS = {"connection", "proxy-connection", "keep-alive", "transfer-encoding",
               "proxy-authorization", "proxy-authenticate", "te", "trailer", "upgrade"}


@dataclass(frozen=True)
class Event:
    method: str
    key: str
    condition: str | None
    precondition: str | None
    request_json: object = None
    status: int | None = None
    request_id: str | None = None
    error_code: str | None = None
    delete_keys: tuple = ()
    delete_errors: tuple = ()

    def report(self):
        evidence = {
            "method": self.method, "key": self.key, "condition": self.condition,
            "precondition": self.precondition, "status": self.status,
            "request_id": self.request_id, "error_code": self.error_code,
        }
        if self.delete_keys:
            evidence.update(delete_keys=self.delete_keys, delete_errors=self.delete_errors)
        print(json.dumps(evidence, sort_keys=True), flush=True)


class Hold:
    def __init__(self, gate, method, key, after, manifest, condition):
        self.gate = gate
        self.method = method
        self.key = key
        self.after = after
        self.manifest = manifest
        self.condition = condition
        self.index = None
        self.arrived = threading.Event()
        self.resume = threading.Event()
        self.done = threading.Event()

    def matches(self, event):
        if event.method != self.method or self.condition and event.condition != self.condition:
            return False
        if self.manifest:
            prefix = self.key.rstrip("/") + "/"
            return event.key.startswith(prefix) and re.fullmatch(
                r"[0-9]+\.manifest", event.key[len(prefix):]
            ) is not None
        return event.key == self.key

    def wait(self, timeout=WAIT):
        if not self.arrived.wait(timeout):
            self.gate.check_errors()
            raise AssertionError(f"timed out waiting to hold {self.method} {self.key}")
        self.gate.check_errors()
        return self.gate.events()[self.index]

    def release(self, timeout=WAIT):
        self.wait(timeout)
        self.resume.set()
        if not self.done.wait(timeout):
            self.gate.check_errors()
            raise AssertionError(f"timed out delivering {self.method} {self.key}")
        self.gate.check_errors()
        return self.gate.events()[self.index]


class _Refused(ValueError):
    """A fixed fixture diagnostic safe to report without raw wire data."""


class Gate:
    def __init__(self, bucket, region, prefix):
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
            raise _Refused("invalid qualification bucket")
        if not re.fullmatch(r"[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+", region):
            raise _Refused("invalid AWS region")
        self.bucket, self.region = bucket, region
        self.prefix = prefix.strip("/")
        if not self.prefix or any(part in ("", ".", "..") for part in self.prefix.split("/")):
            raise _Refused("a distinct qualification prefix is required")
        domain = "amazonaws.com.cn" if region.startswith("cn-") else "amazonaws.com"
        self.host = f"s3.{region}.{domain}"
        self._tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self._tls.load_default_certs()
        self._changed = threading.Condition()
        self._events = []
        self._evidence_bytes = 0
        self._holds = []
        self._error = None
        self._closed = False
        self._server = _Server(("127.0.0.1", 0), _Request)
        self._server.gate = self
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, typ, value, traceback):
        with self._changed:
            self._closed = True
            for h in self._holds:
                h.resume.set()
            self._changed.notify_all()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(WAIT)
        if typ is None:
            self.verify()

    def env(self):
        # The signer uses the real regional Host. Only the loopback proxy hop is
        # HTTP. The gate's independent upstream connection always verifies TLS.
        return {
            "AWS_ENDPOINT_URL": f"http://{self.host}",
            "AWS_ENDPOINT_URL_S3": f"http://{self.host}",
            "AWS_PROXY_URL": f"http://127.0.0.1:{self._server.server_port}",
            "AWS_ALLOW_HTTP": "true",
            "AWS_S3_FORCE_PATH_STYLE": "true",
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        }

    def hold(self, method, key, *, after=False, manifest=False, condition=None):
        self._check_key(key.rstrip("/"))
        h = Hold(self, method, key, after, manifest, condition and condition.lower())
        with self._changed:
            self._holds.append(h)
        return h

    def events(self):
        with self._changed:
            return list(self._events)

    def check_errors(self):
        with self._changed:
            if self._error:
                raise AssertionError(self._error)

    def verify(self):
        self.check_errors()
        with self._changed:
            if not self._events:
                raise AssertionError("server sent no requests to the native AWS gate")
            for h in self._holds:
                if not h.done.is_set():
                    raise AssertionError(f"unexercised or incomplete hold: {h.method} {h.key}")
            # A return from kill only settles the child. Responses for complete
            # requests already in this independent gate must settle here.
            observed = len(self._events)
            if not self._changed.wait_for(
                lambda: self._error or all(e.request_id for e in self._events[:observed]), WAIT
            ):
                raise AssertionError("native S3 did not settle every observed request")
            self.check_errors()

    def wait_for(self, predicate, timeout=WAIT):
        with self._changed:
            def match():
                self.check_errors()
                return next((e for e in self._events if predicate(e)), None)
            result = self._changed.wait_for(match, timeout)
            if not result:
                raise AssertionError("timed out waiting for the expected S3 request")
            return result

    def _check_key(self, key):
        if (key != self.prefix and not key.startswith(self.prefix + "/")
                or any(p in (".", "..") for p in key.split("/"))):
            raise _Refused("S3 request outside qualification prefix")

    def _target(self, method, target, headers, body):
        uri = urlsplit(target)
        if (uri.scheme != "http" or uri.netloc != self.host or uri.fragment
                or headers.get("Host") != self.host
                or not uri.path.startswith(f"/{self.bucket}/") and uri.path != f"/{self.bucket}"):
            raise _Refused("unexpected S3 authority or bucket")
        key = unquote(uri.path[len(self.bucket) + 2:])
        query = parse_qs(uri.query, keep_blank_values=True)
        delete_keys = (key,) if key and method == "DELETE" else ()
        if key:
            self._check_key(key)
        elif (method == "GET" and query.get("list-type") == ["2"]
              and set(query) <= {"list-type", "prefix", "delimiter", "max-keys",
                                 "continuation-token", "start-after", "encoding-type",
                                 "fetch-owner", "x-id"}
              and len(query.get("prefix", [])) == 1):
            prefix = query["prefix"][0]
            # S3's prefix is a byte prefix. Listing "run/fresh" also lists
            # "run/fresher", so the directory boundary has to be present.
            if prefix == self.prefix:
                raise _Refused("S3 listing requires the qualification prefix boundary")
            self._check_key(prefix)
        elif method == "POST" and "delete" in query and set(query) <= {"delete", "x-id"}:
            keys = ET.fromstring(body).findall("{*}Object/{*}Key")
            if not keys:
                raise _Refused("empty S3 bulk delete")
            delete_keys = tuple(item.text or "" for item in keys)
            for deleted in delete_keys:
                self._check_key(deleted)
        else:
            raise _Refused("unscoped bucket operation")
        source = headers.get("x-amz-copy-source")
        if source:
            src_bucket, _, src_key = unquote(source).lstrip("/").partition("/")
            if src_bucket != self.bucket:
                raise _Refused("unexpected copy source bucket")
            self._check_key(src_key)
        auth = headers.get("Authorization", "")
        if not auth.startswith("AWS4-HMAC-SHA256 ") or f"/{self.region}/s3/aws4_request" not in auth:
            raise _Refused("expected a request signed for the qualification S3 region")
        condition = next((h for h in ("if-match", "if-none-match") if h in headers), None)
        document = None
        if method == "PUT" and key.endswith(("/__cluster/state.json", "/__cluster/operations.json")):
            document = json.loads(body)
        event = Event(method, key, condition, headers.get(condition) if condition else None,
                      document, delete_keys=delete_keys)
        return event, uri.path + ("?" + uri.query if uri.query else "")

    def _fail(self, message):
        with self._changed:
            self._error = self._error or message
            for h in self._holds:
                h.arrived.set()
                h.done.set()
            self._changed.notify_all()

    def _park(self, h):
        h.arrived.set()
        if not h.resume.wait(WAIT) or self._closed:
            raise RuntimeError("request hold expired or closed")

    def _exchange(self, method, path, headers, body):
        # Keep the signed path, payload, Host, Authorization and conditions.
        # Python's HTTPSConnection verifies the certificate for this fixed
        # host and does not follow redirects or consult proxy environment.
        conn = HTTPSConnection(self.host, timeout=45, context=self._tls)
        try:
            conn.request(method, path, body=body, headers=headers)
            response = conn.getresponse()
            payload = response.read(MAX_BODY + 1)
            if len(payload) > MAX_BODY:
                raise _Refused("S3 response exceeds qualification fixture limit")
            return response.status, response.headers, payload
        finally:
            conn.close()

    def _forward(self, method, target, headers, body):
        event, path = self._target(method, target, headers, body)
        with self._changed:
            if self._closed or len(self._events) >= MAX_EVENTS:
                raise RuntimeError("gate closed or event limit reached")
            index = len(self._events)
            if event.request_json is not None or (method == "POST" and event.delete_keys):
                self._evidence_bytes += len(body)
                if self._evidence_bytes > MAX_BODY:
                    raise _Refused("captured evidence exceeds the fixture limit")
            self._events.append(event)
            h = next((h for h in self._holds if h.index is None and h.matches(event)), None)
            if h:
                h.index = index
            self._changed.notify_all()
        if h and not h.after:
            self._park(h)
        forwarded = {k: v for k, v in headers.items() if k.lower() not in HOP_HEADERS}
        status, reply_headers, payload = self._exchange(method, path, forwarded, body)
        request_id = reply_headers.get("x-amz-request-id")
        if not request_id:
            raise AssertionError("native S3 response is missing its request ID")
        code = reply_headers.get("x-amz-error-code")
        delete_errors = ()
        if method == "POST" and event.delete_keys and status == 200:
            # DeleteObjects may return HTTP 200 while denying individual keys.
            result = ET.fromstring(payload)
            if result.tag.rsplit("}", 1)[-1] != "DeleteResult":
                raise _Refused("malformed AWS DeleteObjects result")
            delete_errors = tuple((e.findtext("{*}Key"), e.findtext("{*}Code"))
                                  for e in result.findall("{*}Error"))
            if any(key not in event.delete_keys or not error for key, error in delete_errors):
                raise _Refused("AWS DeleteObjects reported an unexpected key or error")
        if status >= 400 and payload:
            try:
                code = ET.fromstring(payload).findtext("{*}Code") or code
            except ET.ParseError:
                pass
        if status in (301, 302, 307, 308):
            raise AssertionError("AWS redirected the request; check the configured region")
        with self._changed:
            self._events[index] = replace(event, status=status, request_id=request_id,
                                          error_code=code, delete_errors=delete_errors)
            self._changed.notify_all()
        if h:
            if h.after:
                self._park(h)
            h.done.set()
        return status, reply_headers, payload


class _Server(ThreadingHTTPServer):
    # Each connection can buffer one bounded body and one bounded reply.
    slots = threading.BoundedSemaphore(32)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            self.gate._fail("S3 fixture connection limit exceeded")
            return
        super().process_request(request, client_address)

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


class _Request(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        # Raw HTTP details (including authorization) are never report content.
        pass

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            # SIGKILL also closes idle keepalives waiting for a request line.
            pass

    def setup(self):
        super().setup()
        self.connection.settimeout(45)

    def _body(self):
        transfer = self.headers.get("Transfer-Encoding")
        if transfer:
            # The native PutPayload normally has a fixed length. Dechunk the
            # wire framing if necessary; content encodings (including signed
            # aws-chunked bodies) remain part of the payload.
            if transfer.lower() != "chunked" or self.headers.get("Content-Length"):
                raise _Refused("unsupported request framing")
            data = bytearray()
            while True:
                line = self.rfile.readline(128)
                if not line.endswith(b"\r\n"):
                    raise _Refused("invalid chunk length")
                size = int(line.split(b";", 1)[0].strip(), 16)
                if size < 0 or size > MAX_BODY - len(data):
                    raise _Refused("S3 request exceeds qualification fixture limit")
                if not size:
                    if self.rfile.readline(128) != b"\r\n":
                        raise _Refused("unexpected request trailers")
                    return bytes(data)
                chunk = self.rfile.read(size)
                if len(chunk) != size or self.rfile.read(2) != b"\r\n":
                    raise _Refused("incomplete request chunk")
                data.extend(chunk)
        size = int(self.headers.get("Content-Length", 0))
        if not 0 <= size <= MAX_BODY:
            raise _Refused("S3 request exceeds qualification fixture limit")
        data = self.rfile.read(size)
        if len(data) != size:
            raise _Refused("incomplete request body")
        return data

    def _relay(self):
        g = self.server.gate
        try:
            body = self._body()
            status, headers, payload = g._forward(self.command, self.path, self.headers, body)
        except Exception as error:
            # Never include raw request/response bodies or credentials in a
            # failure. Wake waiters instead of reporting a timeout much later.
            message = f"S3 qualification gate failed: {type(error).__name__}"
            if isinstance(error, _Refused):
                message += f": {error}"
            g._fail(message)
            self.close_connection = True
            try:
                self.send_error(502)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return
        try:
            self.send_response_only(status)
            for k, v in headers.items():
                if k.lower() not in HOP_HEADERS | {"content-length"}:
                    self.send_header(k, v)
            length = headers.get("Content-Length", "0") if self.command == "HEAD" else str(len(payload))
            self.send_header("Content-Length", length)
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            # A held write can finish after the test has killed its sender.
            self.close_connection = True

    do_PUT = do_GET = do_HEAD = do_POST = do_DELETE = _relay
