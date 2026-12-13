"""Offline checks of timing and routing. Native AWS qualification runs separately."""

from email.message import Message
from http.client import HTTPConnection
import json
import subprocess
import sys
import unittest
from unittest.mock import patch

from gate import Gate


REGION = "us-east-1"
HOST = "s3.us-east-1.amazonaws.com"
BUCKET = "qualification-test"
KEY = "run/fresh/__cluster/operations.json"
URL = f"http://{HOST}/{BUCKET}/{KEY}"
HEADERS = {"Host": HOST, "If-Match": '"old"',
           "Authorization": "AWS4-HMAC-SHA256 Credential=fixture/20261202/us-east-1/s3/aws4_request"}
BODY = b'{"records":[]}'


def response(status=200, code=None, length=None):
    headers = Message()
    headers["x-amz-request-id"] = "wire-id"
    if length:
        headers["Content-Length"] = str(length)
    return status, headers, f"<Error><Code>{code}</Code></Error>".encode() if code else b""


class GateTests(unittest.TestCase):
    def setUp(self):
        self.gate = self.enter_gate()

    def enter_gate(self):
        gate = Gate(BUCKET, REGION, "run/fresh")
        gate.__enter__()
        # Some cases deliberately leave a gate unused or make an invalid
        # request; closure must still wake its workers in that case.
        self.addCleanup(gate.__exit__, Exception, None, None)
        return gate

    def test_delivers_the_original_conditional_put_after_sender_death(self):
        hold = self.gate.hold("PUT", KEY, condition="if-match")
        program = """
import json, sys
from http.client import HTTPConnection
c = HTTPConnection("127.0.0.1", int(sys.argv[1]))
c.request("PUT",sys.argv[2],sys.argv[4].encode(),json.loads(sys.argv[3]))
c.getresponse().read()
"""
        with patch.object(self.gate, "_exchange", return_value=response(412, "PreconditionFailed")) as send:
            with subprocess.Popen([sys.executable, "-c", program, str(self.gate._server.server_port),
                                   URL, json.dumps(HEADERS), BODY.decode()]) as child:
                try:
                    held = hold.wait(5)
                    self.assertEqual(held.request_json, {"records": []})
                    self.assertEqual(held.precondition, '"old"')
                    self.assertIsNone(held.status)
                    send.assert_not_called()
                finally:
                    child.kill()
                    child.wait(5)
                delivered = hold.release(5)
            self.assertEqual((delivered.status, delivered.request_id, delivered.error_code),
                             (412, "wire-id", "PreconditionFailed"))
            method, path, headers, body = send.call_args.args
            self.assertEqual((method, path, body), ("PUT", f"/{BUCKET}/{KEY}", BODY))
            self.assertEqual(headers["Authorization"], HEADERS["Authorization"])
            self.assertEqual(headers["If-Match"], '"old"')
            self.assertEqual(headers["Host"], HOST)
            self.gate.verify()

    def test_can_hold_a_successful_response_and_trace_an_unarmed_retry(self):
        hold = self.gate.hold("PUT", KEY, after=True)
        conn = HTTPConnection("127.0.0.1", self.gate._server.server_port)
        self.addCleanup(conn.close)
        with patch.object(self.gate, "_exchange", return_value=response()):
            conn.request("PUT", URL, BODY, HEADERS)
            event = hold.wait(5)
            self.assertEqual((event.status, event.request_id), (200, "wire-id"))
            # The test has the upstream result even after the client's loss.
            conn.close()
            hold.release(5)
            conn.request("PUT", URL, BODY, HEADERS)
            self.assertEqual(conn.getresponse().status, 200)
            self.assertEqual([e.status for e in self.gate.events()], [200, 200])
            self.gate.verify()

    def test_targets_stay_under_the_configured_bucket_and_prefix(self):
        headers = Message()
        for k, v in HEADERS.items():
            headers[k] = v
        good = f"http://{HOST}/{BUCKET}"
        for method, target, body in (
                ("GET", URL.replace(HOST, "example.com"), b""),
                ("GET", URL.replace(BUCKET, "another-bucket"), b""),
                ("GET", good + "/run/fresher/some-key", b""),
                ("GET", good + "/run/fresh/%2E%2E/outside", b""),
                ("GET", good + "?list-type=2&prefix=run/fresh", b""),
                ("GET", good + "?list-type=2&prefix=run/fresher", b""),
                ("GET", good + "?policy&list-type=2&prefix=run/fresh", b""),
                ("POST", good + "?delete", b"<Delete><Object><Key>other</Key></Object></Delete>")):
            with self.subTest(target=target), self.assertRaises(ValueError):
                self.gate._target(method, target, headers, body)

        event, path = self.gate._target("GET", good + "?list-type=2&prefix=run%2Ffresh%2F",
                                        headers, b"")
        self.assertEqual(path, f"/{BUCKET}?list-type=2&prefix=run%2Ffresh%2F")
        self.assertEqual(event.method, "GET")
        headers["x-amz-copy-source"] = f"/{BUCKET}/outside/file"
        with self.assertRaises(ValueError):
            self.gate._target("PUT", good + "/run/fresh/file", headers, b"")

    def test_bulk_delete_records_per_key_denial_in_a_successful_http_response(self):
        key = "run/fresh/__cluster/lease/abc/beat-0.json"
        url = f"http://{HOST}/{BUCKET}?delete"
        body = f"<Delete><Object><Key>{key}</Key></Object></Delete>".encode()
        errors = f'<DeleteResult xmlns="urn:test"><Error><Key>{key}</Key><Code>AccessDenied</Code></Error></DeleteResult>'
        headers = Message()
        headers["x-amz-request-id"] = "bulk-request"
        c = HTTPConnection("127.0.0.1", self.gate._server.server_port)
        self.addCleanup(c.close)
        with patch.object(self.gate, "_exchange", return_value=(200, headers, errors.encode())):
            c.request("POST", url, body, HEADERS)
            self.assertEqual(c.getresponse().read(), errors.encode())
            event, = self.gate.events()
            self.assertEqual(event.delete_keys, (key,))
            self.assertEqual(event.delete_errors, ((key, "AccessDenied"),))
            self.assertEqual(event.request_id, "bulk-request")
            self.gate.verify()

    def test_head_preserves_object_length(self):
        c = HTTPConnection("127.0.0.1", self.gate._server.server_port)
        self.addCleanup(c.close)
        with patch.object(self.gate, "_exchange", return_value=response(length=99)):
            c.request("HEAD", URL, headers=HEADERS)
            reply = c.getresponse()
            self.assertEqual(reply.getheader("Content-Length"), "99")
            self.assertEqual(reply.read(), b"")
            self.gate.verify()


if __name__ == "__main__":
    unittest.main()
