"""Offline checks for the native qualification's fixture and identity boundary."""

import os
import unittest
from unittest.mock import patch

from aws import AwsError, NativeAws, ROLE_NAMES


RUN = "1234567890abcdef" * 2
ACCOUNT = "123456789012"
FIXTURE = {
    "AWS_REGION": "us-east-1",
    "OMNIGRAPH_S3_TEST_BUCKET": "qualification-test",
    "OMNIGRAPH_S3_TEST_PREFIX": "qualification/native",
    **{f"OMNIGRAPH_S3_TEST_{r.upper()}_ROLE_ARN": f"arn:aws:iam::{ACCOUNT}:role/test/{r}" for r in ROLE_NAMES},
}


class NativeAwsTests(unittest.TestCase):
    def test_invalid_fixture_is_rejected_before_any_aws_request(self):
        for key, value in (
            ("AWS_REGION", "us-east-1/other"),
            ("AWS_ENDPOINT_URL_S3", "http://localhost:9000"),
            ("AWS_ENDPOINT_URL_STS", "https://sts.example.com"),
            ("OMNIGRAPH_S3_TEST_PREFIX", "/"),
            ("OMNIGRAPH_S3_TEST_PREFIX", "disposable/../another"),
            ("OMNIGRAPH_S3_TEST_SERVE_ROLE_ARN", ""),
            ("OMNIGRAPH_S3_TEST_SERVE_ROLE_ARN", FIXTURE["OMNIGRAPH_S3_TEST_ADMIN_ROLE_ARN"]),
            ("OMNIGRAPH_S3_TEST_SERVE_ROLE_ARN", f"arn:aws-cn:iam::{ACCOUNT}:role/test/serve"),
            ("OMNIGRAPH_S3_TEST_BUCKET_OWNER", "wrong"),
        ):
            with self.subTest(key=key, value=value), patch.dict(os.environ, {**FIXTURE, key: value}, clear=True):
                with patch.object(NativeAws, "verify_region") as probe, self.assertRaises(ValueError):
                    NativeAws.from_env(RUN)
                probe.assert_not_called()

    def test_head_bucket_refuses_redirect_mismatched_region_and_missing_request_id(self):
        aws = NativeAws()
        aws.region, aws.bucket = "us-east-1", "qualification-test"
        aws.endpoint = "https://s3.us-east-1.amazonaws.com"
        for status, region, request_id in ((301, aws.region, "req"), (403, "us-west-2", "req"), (403, aws.region, "")):
            with self.subTest(status=status, region=region, request_id=request_id):
                with patch("aws.http.client.HTTPSConnection") as connect:
                    conn = connect.return_value
                    reply = conn.getresponse.return_value
                    reply.status = status
                    reply.getheader.side_effect = {"x-amz-bucket-region": region, "x-amz-request-id": request_id}.get
                    with self.assertRaises(RuntimeError):
                        aws.verify_region()
                    connect.assert_called_once_with("s3.us-east-1.amazonaws.com", timeout=15)
                    conn.request.assert_called_once_with("HEAD", "/qualification-test")
                    conn.close.assert_called_once()

    def test_verified_fixture_uses_a_fresh_prefix_and_only_assumed_credentials(self):
        def cli(service, operation, args, env, endpoint, region):
            self.assertEqual(region, FIXTURE["AWS_REGION"])
            self.assertEqual(endpoint, f"https://{service.removesuffix('api')}.{region}.amazonaws.com")
            if operation == "assume-role":
                arn = args[args.index("--role-arn") + 1]
                name = arn.rsplit("/", 1)[1]
                self.assertEqual(env["AWS_PROFILE"], "source")
                return {
                    "AssumedRoleUser": {"Arn": f"arn:aws:sts::{ACCOUNT}:assumed-role/{name}/test"},
                    "Credentials": {"AccessKeyId": name, "SecretAccessKey": "fixture", "SessionToken": "session",
                                    "Expiration": "2099-01-01T00:00:00Z"},
                }
            self.assertEqual((service, operation), ("s3api", "list-objects-v2"))
            self.assertEqual(args[args.index("--prefix") + 1], f"qualification/native/native-takeover-{RUN}/")
            self.assertEqual(args[args.index("--expected-bucket-owner") + 1], ACCOUNT)
            self.assertEqual(env["AWS_ACCESS_KEY_ID"], "admin")
            return {"Contents": []}

        with patch.dict(os.environ, {**FIXTURE, "AWS_PROFILE": "source"}, clear=True):
            with patch.object(NativeAws, "verify_region"), patch("aws.aws_cli", side_effect=cli) as calls:
                aws = NativeAws.from_env(RUN)
                self.assertEqual(aws.trial("trial-1"), f"qualification/native/native-takeover-{RUN}/trial-1")
                for role in ROLE_NAMES:
                    child = aws.env(role)
                    self.assertEqual(child["AWS_ACCESS_KEY_ID"], role)
                    self.assertNotIn("AWS_PROFILE", child)
                self.assertEqual(calls.call_count, len(ROLE_NAMES) + 1)
                with self.assertRaises(ValueError):
                    aws.get_json(aws.prefix + "/../different/state.json")
                self.assertEqual(calls.call_count, len(ROLE_NAMES) + 1)

    def test_only_s3_no_such_key_proves_an_absent_record(self):
        aws = NativeAws()
        for code in ("NoSuchKey", "AccessDenied", "NoSuchBucket"):
            with self.subTest(code=code), patch.object(aws, "_s3", side_effect=AwsError("get-object", code)):
                if code == "NoSuchKey":
                    self.assertIsNone(aws.get_json("key"))
                else:
                    with self.assertRaises(AwsError):
                        aws.get_json("key")
