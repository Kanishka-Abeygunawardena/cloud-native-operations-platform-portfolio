"""Configuration and credential isolation for the Fargate SQS task."""

import http.client
import json
import re
from contextlib import closing
from datetime import UTC, datetime


REGIONS = {"us-east-1", "ap-south-1", "ap-southeast-2"}
ECS_URI = "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"
ROLE_PATH = re.compile(r"/v2/credentials/[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
ECS_VARIABLES = {"AWS_EXECUTION_ENV", "AWS_REGION", "AWS_DEFAULT_REGION", "AWS_EC2_METADATA_DISABLED"}
TLS_OVERRIDES = {"BOTO_CONFIG", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE", "SSL_CERT_FILE", "SSL_CERT_DIR",
                 "PYTHONHTTPSVERIFY", "SQS_ENDPOINT_URL", "SQS_AWS_ENDPOINT_URL"}


def queue_identity(region, account, run_id):
    if (region not in REGIONS or not re.fullmatch(r"[0-9]{12}", account or "")
            or not re.fullmatch(r"[a-z][a-z0-9-]{1,16}[a-z0-9]", run_id or "") or "--" in run_id):
        raise ValueError("Invalid managed SQS deployment identity.")
    endpoint = f"https://sqs.{region}.amazonaws.com"
    return endpoint, f"ops-demo-{run_id}-jobs"


def ecs_environment(env, region, *, task_role):
    if (env.get("AWS_EXECUTION_ENV") != "AWS_ECS_FARGATE"
            or env.get("AWS_REGION", env.get("AWS_DEFAULT_REGION")) != region
            or any(key in env and env[key] != region for key in ("AWS_REGION", "AWS_DEFAULT_REGION"))
            or env.get("AWS_EC2_METADATA_DISABLED", "true") != "true"
            or TLS_OVERRIDES.intersection(env)
            or any(key.startswith("AWS_") and key not in ECS_VARIABLES | {ECS_URI} for key in env)):
        raise ValueError("Unexpected managed SQS environment.")
    path = env.get(ECS_URI)
    if task_role:
        if not path or not ROLE_PATH.fullmatch(path):
            raise ValueError("Missing ECS task-role credential path.")
    elif ECS_URI in env:
        raise ValueError("This container must run without a task role.")
    return path


def fetch_task_credentials(path):
    # The endpoint has no configurable host, redirect, proxy, or authentication token source.
    if not ROLE_PATH.fullmatch(path):
        raise ValueError("Invalid ECS task-role credential path.")
    with closing(http.client.HTTPConnection("169.254.170.2", timeout=2)) as connection:
        connection.request("GET", path)
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError("ECS credential delivery failed.")
        payload = response.read(8193)
        if len(payload) > 8192:
            raise ValueError("Unexpected ECS credential response.")
        return json.loads(payload)


def task_session(region, account, run_id, path, *, fetch=fetch_task_credentials):
    from botocore.credentials import CredentialProvider, CredentialResolver, RefreshableCredentials
    from botocore.exceptions import CredentialRetrievalError
    from botocore.loaders import Loader
    from botocore.session import Session

    def refresh():
        try:
            result = fetch(path)
            fields = {target: result[key] for target, key in (("access_key", "AccessKeyId"),
                      ("secret_key", "SecretAccessKey"), ("token", "Token"), ("expiry_time", "Expiration"))}
            expiry = datetime.fromisoformat(fields["expiry_time"])
            if (result.get("RoleArn") != f"arn:aws:iam::{account}:role/ops-demo-{run_id}-broker-task"
                    or expiry.tzinfo is None or expiry <= datetime.now(UTC)
                    or not all(isinstance(value, str) and value.strip() for value in fields.values())):
                raise ValueError("Unexpected ECS credentials.")
            return fields
        except Exception:
            raise CredentialRetrievalError(provider="ecs-task-role", error_msg="Unavailable or invalid credentials.") from None

    class TaskRole(CredentialProvider):
        METHOD = "ecs-task-role"

        def load(self):
            return RefreshableCredentials.create_from_metadata(
                metadata=refresh(), refresh_using=refresh, method=self.METHOD,
            )

    session = Session(session_vars={"profile": (None, None, None, None)})
    for key, value in {"region": region, "config_file": "/dev/null", "credentials_file": "/dev/null",
                       "data_path": "", "ca_bundle": None}.items():
        session.set_config_variable(key, value)
    session.register_component("credential_provider", CredentialResolver([TaskRole()]))
    session.register_component("data_loader", Loader([Loader.BUILTIN_DATA_PATH], include_default_search_paths=False))
    return session
