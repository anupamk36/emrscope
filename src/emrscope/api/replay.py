"""Explicitly approved, single-submit EMR replay. No writes to the shared JAR."""
import hashlib
import json
import logging
import re
import threading
import time
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from botocore.validate import validate_parameters
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from emrscope.config import emrscope_home

_ONCE = Config(retries={"total_max_attempts": 1})


class Sandbox(BaseModel):
    """Locally approved, pre-staged functional fixtures, never supplied by the browser."""
    model_config = ConfigDict(extra="forbid")
    snapshot: str = Field(pattern=r"^[\w.-]{1,100}$")
    environment: str
    root: str = Field(pattern=r"^s3://[a-z0-9.-]+/func-test/emrscope-[a-zA-Z0-9_-]{1,64}$")
    baseline_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    datasets: dict[str, Literal["json", "parquet", "orc"]] = Field(min_length=1, max_length=32)
    isolated: Literal[True]

    def destination(self, variant: str) -> str:
        # Each variant gets its own prefix so the two runs can never write to the same place.
        return f"{self.root}-{variant}/"

    def pairs(self) -> list[dict]:
        if not all(re.fullmatch(r"[\w=-]+(?:/[\w=-]+)*", path) for path in self.datasets):
            raise ValueError("Invalid relative dataset path.")
        return [{"format": fmt, "paths": [self.destination(v) + path for v in ("baseline", "candidate")]}
                for path, fmt in self.datasets.items()]

    def inventory(self, s3, account: str) -> str:
        fingerprints = []
        for variant in ("baseline", "candidate"):
            uri = urlsplit(self.destination(variant))
            prefix = uri.path.lstrip("/")
            digest = hashlib.sha256()
            nonempty = False
            for page in s3.get_paginator("list_objects_v2").paginate(
                    Bucket=uri.netloc, Prefix=prefix, ExpectedBucketOwner=account):
                for obj in page.get("Contents", []):
                    name = obj["Key"].removeprefix(prefix)
                    if not obj["Key"].startswith(prefix) or not obj.get("ETag"):
                        raise ValueError("Cannot verify the fixture inventory.")
                    if any(name == p or name.startswith(p + "/") for p in self.datasets):
                        raise ValueError("An output destination already contains data. Use a fresh sandbox.")
                    nonempty |= obj["Size"] > 0
                    digest.update(json.dumps([name, obj["Size"], obj["ETag"]]).encode())
            if not nonempty:
                raise ValueError("Stage nonempty frozen inputs in both functional contexts.")
            fingerprints.append(digest.hexdigest())
        if fingerprints[0] != fingerprints[1]:
            raise ValueError("Staged keys, sizes or ETags differ between baseline and candidate.")
        return fingerprints[0]


def sandbox(run_key: str, environment: str) -> Sandbox:
    path = emrscope_home() / "replays" / f"{run_key}.json"
    if not path.is_file():
        raise ValueError(f"Stage identical frozen inputs and configure replays/{run_key}.json before launch.")
    try:
        spec = Sandbox.model_validate_json(path.read_bytes())
    except ValidationError:
        raise ValueError("Invalid local QA replay configuration.") from None
    if spec.environment != environment:
        raise ValueError("Replay configuration does not match the original environment.")
    spec.pairs()
    return spec


# Only fixed scripts are passed to bash. The original Spark arguments remain separate argv entries.
_RUN = """set -eu
remaining=$(( $1 - $(date +%s) ))
shift
test "$remaining" -gt 0
timeout --kill-after=30s "$remaining" "$@"
"""


def steps(plan: dict, execution: dict, spec: Sandbox | None, prefix: str, deadline: int) -> list[dict]:
    submission = plan["submission"]
    original = execution["step"]["Config"]["Args"]
    if spec and ("--context" in submission["parameters"] or submission["hidden_arguments"]):
        raise ValueError("An existing context or unsupported arguments need review before replay.")
    index = original.index(submission["jar"])
    commands = []
    for run in plan["runs"]:
        variant = run["variant"]
        if not spec and variant == "baseline":
            continue
        args = original.copy()
        args[index] = run["jar"]
        if spec:
            args.extend(["--context", "func/" + spec.destination(variant).rstrip("/").split("/")[-1]])
        commands.append((variant, args))
    if spec:
        commands.append(("validate", [original[0], f"{prefix}/compare_outputs.py", json.dumps(spec.pairs())]))
    trial_id = prefix.split("/")[-1]
    new = plan["mode"] == "replace"
    work = []
    for i, (name, args) in enumerate(commands):
        script = _RUN
        if spec and not new:
            # CANCEL_AND_WAIT could cancel unrelated jobs. Gate on the preceding step
            # succeeding on the same primary; fail closed if the primary is replaced.
            gate = 'gate="/tmp/emrscope-$0"\n'
            before = ['mkdir -m 700 "$gate"', 'test -f "$gate/baseline"', 'test -f "$gate/candidate"'][i]
            after = ['touch "$gate/baseline"', 'touch "$gate/candidate"',
                     'rm "$gate/baseline" "$gate/candidate" && rmdir "$gate"'][i]
            script = gate + before + " || exit 1\n" + _RUN + after
        work.append({"Name": f"emrscope-{trial_id}-{name}",
                     "ActionOnFailure": "TERMINATE_CLUSTER" if new else "CONTINUE",
                     "HadoopJarStep": {"Jar": "command-runner.jar",
                                       "Args": ["bash", "-c", script, trial_id, str(deadline), *args]}})
    return work


def launch(session, account: str, plan: dict, execution: dict, spec: Sandbox | None, experiment_id: str,
           candidate: Path, checksum: str, minutes: int) -> dict:
    if plan["warnings"] or plan["blockers"] or plan["mode"] not in ("reuse", "replace", "serverless"):
        raise ValueError("Resolve all replay warnings before launch.")
    serverless = plan["mode"] == "serverless"
    emr = session.client("emr-serverless" if serverless else "emr", config=_ONCE)
    s3 = session.client("s3", config=_ONCE)
    bucket = execution["bucket"]
    key = f"emrscope/experiments/{experiment_id}"
    prefix = f"s3://{bucket}/{key}"
    deadline = int(time.time()) + minutes * 60
    cluster = plan["cluster"]
    cid = cluster["id"]
    new = plan["mode"] == "replace"
    original = execution["step"]
    if serverless:
        driver = original["jobDriver"]["sparkSubmit"]
        entry = next(r["jar"] for r in plan["runs"] if r["variant"] == "candidate")
        params = {**execution["launch"], "name": f"emrscope-{experiment_id}", "clientToken": experiment_id,
                  "jobDriver": {"sparkSubmit": {**driver, "entryPoint": entry}},
                  "executionTimeoutMinutes": min(minutes, original.get("executionTimeoutMinutes") or minutes)}
        operation = "StartJobRun"
    else:
        work = steps(plan, execution, spec, prefix, deadline)
        role = original.get("ExecutionRoleArn")
        if new:
            params = {**execution["launch"], "Name": f"emrscope-{experiment_id}", "Steps": work,
                      "Tags": [{"Key": "emrscope-experiment", "Value": experiment_id}]}
            if role:
                params["StepExecutionRoleArn"] = role
            operation = "RunJobFlow"
        else:
            params = {"JobFlowId": cid, "Steps": work}
            if role:
                params["ExecutionRoleArn"] = role
            operation = "AddJobFlowSteps"
    validate_parameters(params, emr.meta.service_model.operation_model(operation).input_shape)
    data = candidate.read_bytes()
    if hashlib.sha256(data).hexdigest() != checksum:
        raise ValueError("The candidate JAR changed after validation.")
    shared = plan["current_object"]
    source = {"Bucket": bucket, "Key": execution["key"]}
    if shared.get("VersionId"):
        source["VersionId"] = shared["VersionId"]
    if spec:
        stream = s3.get_object(**source, IfMatch=shared["ETag"], ExpectedBucketOwner=account)["Body"]
        try:
            if hashlib.file_digest(stream, "sha256").hexdigest() != spec.baseline_sha256:
                raise ValueError("The original JAR does not match the approved build checksum.")
        finally:
            stream.close()
    if plan["mode"] == "reuse":
        live = emr.describe_cluster(ClusterId=cid)["Cluster"]
        if live["Status"]["State"] != "WAITING" or live.get("StepConcurrencyLevel", 1) != 1:
            raise ValueError("Original cluster is no longer idle or has concurrent steps enabled.")
    filename = execution["key"].rsplit("/", 1)[1]
    uploads = [(f"candidate/{filename}", data)]
    if spec:
        fixture = urlsplit(spec.root)
        s3.put_object(Bucket=fixture.netloc, Key=fixture.path.lstrip("/") + ".reserved", Body=experiment_id.encode(),
                      IfNoneMatch="*", ExpectedBucketOwner=account)
        uploads.append(("compare_outputs.py", Path(__file__).with_name("compare_outputs.py").read_bytes()))
    s3.copy_object(Bucket=bucket, Key=f"{key}/baseline/{filename}", CopySource=source,
                   CopySourceIfMatch=shared["ETag"], IfNoneMatch="*", ExpectedBucketOwner=account,
                   ExpectedSourceBucketOwner=account)
    for name, body in uploads:
        s3.put_object(Bucket=bucket, Key=f"{key}/{name}", Body=body, IfNoneMatch="*", ExpectedBucketOwner=account)
    if time.time() >= deadline:
        raise ValueError("Deadline elapsed before EMR submission. No steps were submitted.")
    if serverless:
        response = emr.start_job_run(**params)
        if response.get("applicationId") != cid or not response.get("jobRunId") or response["jobRunId"] == cluster["step"]:
            raise ValueError("Unexpected submission response. Check the Serverless application before retrying.")
        ids = [response["jobRunId"]]
    elif new:
        cid = emr.run_job_flow(**params)["JobFlowId"]
        ids = []
    else:
        live = emr.describe_cluster(ClusterId=cid)["Cluster"]
        if live["Status"]["State"] != "WAITING" or live.get("StepConcurrencyLevel", 1) != 1:
            raise ValueError("Original cluster is no longer idle or has concurrent steps enabled.")
        ids = emr.add_job_flow_steps(**params)["StepIds"]

    def expire():
        try:
            if serverless:
                target = {"applicationId": cid, "jobRunId": ids[0]}
                if emr.get_job_run(**target)["jobRun"]["state"] in {"SUBMITTED", "QUEUED", "PENDING", "SCHEDULED", "RUNNING"}:
                    emr.cancel_job_run(**target)
            elif new:
                cluster = emr.describe_cluster(ClusterId=cid)["Cluster"]
                if cluster["Status"]["State"] not in ("TERMINATING", "TERMINATED", "TERMINATED_WITH_ERRORS"):
                    emr.terminate_job_flows(JobFlowIds=[cid])
            else:
                active = [s["Id"] for s in emr.list_steps(ClusterId=cid, StepIds=ids)["Steps"]
                          if s["Status"]["State"] in ("PENDING", "RUNNING")]
                if active:
                    emr.cancel_steps(ClusterId=cid, StepIds=active)
        except (ClientError, BotoCoreError):
            logging.error("Experiment deadline cleanup failed for %s. Check EMR immediately.", cid)

    watchdog = threading.Timer(max(0, deadline - time.time()), expire)
    watchdog.daemon = True
    watchdog.start()
    return {"cluster_id": cid, "names": [params["name"]] if serverless else [s["Name"] for s in work], "ids": ids,
            **({"architecture": cluster.get("architecture"),
                "flex": (original.get("flexExecution") or {}).get("enabled", False)} if serverless else {}),
            "mode": plan["mode"], "deadline": deadline, "region": cluster["region"],
            "environment": plan["submission"]["environment"],
            "historical": None if spec else {"key": f"{cluster['id']}__{cluster['step']}",
                                              "seconds": plan["baseline_s"],
                                              "usage": _usage(original) if serverless else {}}}


def _usage(job: dict) -> dict:
    values = {}
    for prefix in ("billed", "total"):
        usage = job.get(f"{prefix}ResourceUtilization") or {}
        for key in ("vCPUHour", "memoryGBHour", "storageGBHour"):
            if usage.get(key) is not None:
                values[f"{prefix}_{key}"] = usage[key]
    if job.get("queuedDurationMilliseconds") is not None:
        values["queued_ms"] = job["queuedDurationMilliseconds"]
    return values


def metrics(report: dict | None) -> dict | None:
    summaries = (report or {}).get("summaries") or {}
    if not summaries.get("health"):
        return None
    values = dict(summaries["health"])
    stages = summaries.get("stages", [])
    values["slowest_stage_ms"] = max((s["duration_ms"] for s in stages if s.get("duration_ms") is not None),
                                     default=None)
    # Older reports lack these totals. Only sum stages if they cover every task attempt.
    if stages and sum(s["tasks"] for s in stages) == values.get("tasks"):
        for key in ("shuffle_write_bytes", "output_bytes"):
            if key not in values and all(s.get(key) is not None for s in stages):
                values[key] = sum(s[key] for s in stages)
    return values


def progress(emr, run: dict) -> dict:
    cid = run["cluster_id"]
    if run["mode"] == "serverless":
        job_id = run["ids"][0]
        job = emr.get_job_run(applicationId=cid, jobRunId=job_id)["jobRun"]
        if job.get("applicationId") != cid or job.get("jobRunId") != job_id:
            raise ValueError("Serverless returned an unexpected candidate job.")
        state = job["state"]
        baseline = run["historical"]
        result = {"cluster_id": cid, "job_id": job_id, "states": [state],
                  "run_keys": [baseline["key"], f"{cid}__{job_id}"]}
        if state in {"FAILED", "CANCELLED", "CANCELED"}:
            return {**result, "status": "failed"}
        if state != "SUCCESS":
            return {**result, "status": "running"}
        duration = job.get("totalExecutionDurationSeconds")
        if duration is None or job.get("attempt", 1) > 1:
            raise ValueError("Cannot compare Serverless runs without a single-attempt execution duration.")
        return {**result, "status": "completed", "baseline_s": baseline["seconds"], "candidate_s": duration,
                "usage": [baseline["usage"], _usage(job)]}
    if run["ids"]:
        steps = emr.list_steps(ClusterId=cid, StepIds=run["ids"])["Steps"]
    else:
        steps = emr.list_steps(ClusterId=cid)["Steps"]
    by_name = {s["Name"]: s for s in steps}
    states = [by_name.get(n, {}).get("Status", {}).get("State", "AWAITING") for n in run["names"]]
    result = {"cluster_id": cid, "states": states}
    pair = [by_name[n] for n in run["names"][:2] if n in by_name]
    if len(pair) == len(run["names"][:2]):
        result["run_keys"] = ([run["historical"]["key"]] if run.get("historical") else []) + [
            f"{cid}__{s['Id']}" for s in pair]
    if any(s in {"FAILED", "CANCELLED", "INTERRUPTED"} for s in states):
        return {**result, "status": "failed"}
    if states != ["COMPLETED"] * len(run["names"]):
        state = emr.describe_cluster(ClusterId=cid)["Cluster"]["Status"]["State"]
        return {**result, "status": "failed" if state.startswith("TERMINATED") else "running"}
    times = [s["Status"].get("Timeline", {}) for s in pair]
    if any(not t.get("StartDateTime") or not t.get("EndDateTime") for t in times):
        return {**result, "status": "running"}
    durations = [(t["EndDateTime"] - t["StartDateTime"]).total_seconds() for t in times]
    if run["mode"] == "replace":
        state = emr.describe_cluster(ClusterId=cid)["Cluster"]["Status"]["State"]
        if not state.startswith("TERMINATED"):
            result["waiting_for_logs"] = True
    if baseline := run.get("historical"):
        return {**result, "status": "completed", "baseline_s": baseline["seconds"], "candidate_s": durations[0]}
    return {**result, "status": "validated", "baseline_s": durations[0], "candidate_s": durations[1]}
