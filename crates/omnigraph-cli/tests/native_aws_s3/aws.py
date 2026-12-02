"""AWS identity and direct storage observations for the native takeover test."""

import datetime
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import uuid


ROLE_NAMES = ("admin", "serve", "deny_lease_delete", "deny_supersede", "deny_operation_stamp")
ROLE_ARN = re.compile(r"arn:(aws(?:-us-gov|-cn)?):iam::([0-9]{12}):role/([A-Za-z0-9+=,.@_/-]+)")


def required(key):
    value = os.environ.get(key, "").strip()
    if not value:
        raise ValueError(f"native AWS qualification requires {key}")
    return value


def aws_cli(service, operation, args, env, endpoint, region):
    result = subprocess.run(
        ["aws", "--no-cli-pager", "--region", region, "--endpoint-url", endpoint,
         "--output", "json", service, operation, *args],
        env=env, capture_output=True, text=True, timeout=75,
    )
    if result.returncode:
        # Never print raw SDK metadata, credential-process output or debug logs.
        match = re.search(r"An error occurred \(([A-Za-z0-9_.-]+)\)", result.stderr)
        code = match.group(1) if match else f"AWS CLI exit {result.returncode}"
        raise AwsError(operation, code)
    return json.loads(result.stdout) if result.stdout.strip() else {}


class AwsError(RuntimeError):
    def __init__(self, operation, code):
        self.code = code
        super().__init__(f"native AWS {operation} failed ({code})")


class NativeAws:
    @classmethod
    def from_env(cls, run_id):
        if not re.fullmatch(r"[a-f0-9]{32}", run_id):
            raise ValueError("invalid qualification run ID")
        aws = cls()
        aws.region = os.environ.get("AWS_REGION") or required("AWS_DEFAULT_REGION")
        if not re.fullmatch(r"[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+", aws.region):
            raise ValueError("invalid AWS region")
        aws.bucket = required("OMNIGRAPH_S3_TEST_BUCKET")
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", aws.bucket):
            raise ValueError("OMNIGRAPH_S3_TEST_BUCKET must name a general-purpose S3 bucket")
        base = required("OMNIGRAPH_S3_TEST_PREFIX").strip("/")
        if not re.fullmatch(r"[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*", base) or any(
            part in (".", "..") for part in base.split("/")
        ):
            raise ValueError("OMNIGRAPH_S3_TEST_PREFIX must name a disposable S3 key prefix")
        aws.prefix = f"{base}/native-takeover-{run_id}"
        partition = ("aws-cn" if aws.region.startswith("cn-") else
                     "aws-us-gov" if aws.region.startswith("us-gov-") else "aws")
        domain = "amazonaws.com.cn" if partition == "aws-cn" else "amazonaws.com"
        aws.endpoint = f"https://s3.{aws.region}.{domain}"
        aws.sts_endpoint = f"https://sts.{aws.region}.{domain}"
        for key in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT", "AWS_ENDPOINT_URL_S3"):
            if os.environ.get(key) and os.environ[key].rstrip("/") != aws.endpoint:
                raise ValueError(f"{key} must not redirect native AWS qualification")
        if os.environ.get("AWS_ENDPOINT_URL_STS", aws.sts_endpoint).rstrip("/") != aws.sts_endpoint:
            raise ValueError("AWS_ENDPOINT_URL_STS must name the regional AWS STS endpoint")
        aws.roles = {}
        for role in ROLE_NAMES:
            arn = required(f"OMNIGRAPH_S3_TEST_{role.upper()}_ROLE_ARN")
            match = ROLE_ARN.fullmatch(arn)
            if not match or match.group(1) != partition or arn in aws.roles.values():
                raise ValueError(f"{role} must have a distinct role ARN in the AWS region's partition")
            aws.roles[role] = arn
        aws.account = os.environ.get("OMNIGRAPH_S3_TEST_BUCKET_OWNER", aws.roles["admin"].split(":")[4])
        if not re.fullmatch(r"[0-9]{12}", aws.account):
            raise ValueError("OMNIGRAPH_S3_TEST_BUCKET_OWNER must be a 12-digit AWS account ID")
        aws.sessions = {}
        aws.verify_region()
        for role in ROLE_NAMES:
            aws.env(role)
        if aws.keys(aws.prefix + "/"):
            raise RuntimeError("unexpected objects under the newly generated qualification prefix")
        return aws

    def verify_region(self):
        # AWS includes the bucket's region even on an unauthenticated HeadBucket.
        # Do not follow a redirect, use a configured proxy, or relax TLS validation.
        host = self.endpoint.removeprefix("https://")
        conn = http.client.HTTPSConnection(host, timeout=15)
        try:
            conn.request("HEAD", "/" + self.bucket)
            result = conn.getresponse()
            region = result.getheader("x-amz-bucket-region")
            request_id = result.getheader("x-amz-request-id")
            if result.status not in (200, 403) or region != self.region or not request_id:
                raise RuntimeError(f"HeadBucket could not verify native endpoint {host} and region {self.region}")
            print(f"HeadBucket endpoint={self.endpoint} region={region} request_id={request_id}", flush=True)
        finally:
            conn.close()

    def env(self, role="serve"):
        now = datetime.datetime.now(datetime.timezone.utc)
        if role not in self.sessions or self.sessions[role][0] <= now + datetime.timedelta(minutes=10):
            source = os.environ.copy()
            for key in ("AWS_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE", "SSL_CERT_FILE",
                        "SSL_CERT_DIR", "AWS_DATA_PATH", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_STS"):
                source.pop(key, None)
            source.update(AWS_CLI_AUTO_PROMPT="off", AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true")
            arn = self.roles[role]
            result = aws_cli("sts", "assume-role", [
                "--role-arn", arn, "--role-session-name", f"omni-{role}-{uuid.uuid4().hex[:12]}",
            ], source, self.sts_endpoint, self.region)
            sts_user = result["AssumedRoleUser"]["Arn"]
            partition, account, name = arn.split(":")[1], arn.split(":")[4], arn.rsplit("/", 1)[1]
            if not sts_user.startswith(f"arn:{partition}:sts::{account}:assumed-role/{name}/"):
                raise RuntimeError(f"STS returned an unexpected identity for {role}")
            creds = result["Credentials"]
            until = datetime.datetime.fromisoformat(creds["Expiration"].replace("Z", "+00:00"))
            self.sessions[role] = until, {
                "AWS_ACCESS_KEY_ID": creds["AccessKeyId"],
                "AWS_SECRET_ACCESS_KEY": creds["SecretAccessKey"],
                "AWS_SESSION_TOKEN": creds["SessionToken"],
            }

        # Neither a developer's emulator profile nor another credential provider
        # may change the identity or endpoint of a server or storage observation.
        env = {
            k: v for k, v in os.environ.items()
            if not k.startswith("AWS_") and k.lower() not in (
                "http_proxy", "https_proxy", "all_proxy", "ssl_cert_file", "ssl_cert_dir",
                "requests_ca_bundle", "curl_ca_bundle",
            )
        }
        env.update(self.sessions[role][1], AWS_CONFIG_FILE=os.devnull, AWS_SHARED_CREDENTIALS_FILE=os.devnull,
                   AWS_REGION=self.region, AWS_DEFAULT_REGION=self.region, AWS_ENDPOINT_URL_S3=self.endpoint,
                   AWS_S3_FORCE_PATH_STYLE="true", AWS_EC2_METADATA_DISABLED="true", AWS_MAX_ATTEMPTS="2")
        return env

    def trial(self, name):
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", name):
            raise ValueError(f"invalid trial name {name!r}")
        return f"{self.prefix}/{name}"

    def _s3(self, operation, key, *args):
        if not key.startswith(self.prefix + "/") or ".." in key.split("/"):
            raise ValueError("S3 observation outside the qualification prefix")
        return aws_cli("s3api", operation, [
            "--bucket", self.bucket, "--expected-bucket-owner", self.account, *args,
        ], self.env("admin"), self.endpoint, self.region)

    def get_json(self, key):
        with tempfile.TemporaryDirectory() as temp:
            target = Path(temp) / "object"
            try:
                self._s3("get-object", key, "--key", key, str(target))
            except AwsError as error:
                if error.code == "NoSuchKey":
                    return None
                raise
            return json.loads(target.read_bytes())

    def keys(self, prefix):
        # Only list control/lease records in this suite's fresh prefix. A
        # truncated list cannot prove absence.
        result = self._s3("list-objects-v2", prefix, "--prefix", prefix, "--max-items", "1000")
        if result.get("NextToken"):
            raise RuntimeError("native AWS qualification exceeded the object inventory limit")
        return [item["Key"] for item in result.get("Contents", [])]
