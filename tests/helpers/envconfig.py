"""Synthetic environments shared by the tests."""
from pathlib import Path

import yaml

_ENVS = [
    ("dev-usw2", "900000000003", "us-west-2"),
    ("qa-usw2", "900000000001", "us-west-2"),
    ("qa-usw2-stg", "900000000001", "us-west-2"),
    ("qa-euc1-int", "900000000001", "eu-central-1"),
    ("prod-usw2", "900000000002", "us-west-2"),
    ("prod-euc1", "900000000002", "eu-central-1"),
]


def _environment(name: str, account: str, region: str) -> dict:
    base = f"s3://{name}-app"
    env = {"name": name, "account": account, "region": region, "production": name.startswith("prod-"),
           "jar_root": f"{base}-resources-s3/code/spark/",
           "log_roots": {
               "serverless": [f"{base}-data-s3/emr-serverless/logs/Producer/",
                              f"{base}-logs-s3/emr-serverless/Producer/",
                              f"{base}-logs-s3/emr-serverless/"],
               "provisioned": [f"{base}-{suffix}-s3/emr/logs/{job}/"
                               for suffix in ("data", "logs") for job in ("ClassifierBatch", "TestAutomation")]}}
    if name.startswith("qa-usw2"):
        env["paired_fixture"] = {"jar": "app-classifier.jar", "main_class": "com.example.classifier.Main"}
    return env


def config_dict() -> dict:
    return {"source": {"owner": "example-org", "pull_requests": True},
            "environments": [_environment(*e) for e in _ENVS]}


def write_config(home: Path) -> None:
    home.mkdir(parents=True, exist_ok=True)
    (home / "config.yaml").write_text(yaml.safe_dump(config_dict()))
