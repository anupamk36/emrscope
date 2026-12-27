"""Spark submission discovery. Never persist raw submission arguments."""
import hashlib
import json
import re
import shlex
import uuid

from botocore.exceptions import ClientError

from emrscope.auth import make_client
from emrscope.config import Environment, load_config
from emrscope.collect.sparksubmit import parse_spark_submit_args
from emrscope.redact import redact_conf

_PARAMS = {"--project", "--env", "--profile", "--app", "--start_date", "--end_date",
           "--processing_id", "--context", "--clinical_studies", "--entities"}
_SPARK = {"spark.executor.cores", "spark.executor.memory", "spark.executor.memoryOverhead",
          "spark.executor.instances", "spark.driver.cores", "spark.driver.memory",
          "spark.sql.shuffle.partitions", "spark.dynamicAllocation.enabled",
          "spark.dynamicAllocation.minExecutors", "spark.dynamicAllocation.maxExecutors"}


def _submission(args: list[str], environments: list[Environment]) -> dict:
    if not args or args[0] not in ("spark-submit", "/usr/bin/spark-submit", "/bin/spark-submit"):
        raise ValueError("This preview requires a direct spark-submit step, not a wrapper.")
    # Consume option values first: a --jars dependency is not the application.
    allowed = {"--class", "--conf", "--master", "--deploy-mode", "--name", "--queue",
               "--executor-memory", "--executor-cores", "--num-executors", "--driver-memory",
               "--driver-cores", "--driver-java-options", "--driver-class-path", "--jars", "--files",
               "--archives", "--properties-file", "--packages", "--exclude-packages",
               "--repositories", "--driver-library-path", "--proxy-user", "--total-executor-cores"}
    main = None
    flags = iter(enumerate(args[1:], 1))
    for index, option in flags:
        if not option.startswith("-"):
            break
        if option in ("--verbose", "--supervise"):
            continue
        flag, sep, value = option.partition("=")
        if flag not in allowed:
            raise ValueError("Unsupported Spark option before the application JAR.")
        if not sep:
            _, value = next(flags, (0, ""))
        if not value or value.startswith("--"):
            raise ValueError("Missing Spark option value before the application JAR.")
        if flag == "--class":
            if main or not re.fullmatch(r"[a-zA-Z_$][\w$]*(?:\.[a-zA-Z_$][\w$]*)*", value):
                raise ValueError("Expected one valid Spark main class.")
            main = value
    else:
        raise ValueError("Missing Spark application JAR.")
    if not main:
        raise ValueError("Missing Spark main class.")
    jar = args[index]
    env = next((e.name for e in environments
                if e.jar_root and jar.startswith(e.jar_root)
                and re.fullmatch(r"[\w.-]+\.jar", jar[len(e.jar_root):])), None)
    if not env or args.count(jar) != 1:
        raise ValueError("Expected one Spark application JAR under a configured jar_root "
                         "for this account and region.")
    params = {}
    hidden = False
    values = iter(args[index + 1:])
    for arg in values:
        key, sep, value = arg.partition("=")
        if key not in _PARAMS:
            hidden = True
            continue
        if not sep:
            value = next(values, "")
        if key in params or value.startswith("-") or not re.fullmatch(r"[\w.,/-]{1,256}", value):
            raise ValueError("Check the step for duplicate, missing or unsupported application arguments.")
        params[key] = value
    if params.get("--env", env) != env:
        raise ValueError("The step environment does not match the resources bucket.")
    spark = parse_spark_submit_args(args[1:index])
    if spark.get("spark.yarn.submit.waitAppCompletion", "true").lower() != "true":
        raise ValueError("Replay requires Spark to wait for application completion.")
    return {"jar": jar, "main_class": main, "environment": env,
            "parameters": redact_conf(params), "hidden_arguments": hidden,
            "spark_overrides": redact_conf({k: v for k, v in spark.items() if k in _SPARK})}


def _pick(source: dict, *fields: str) -> dict:
    return {k: source[k] for k in fields if source.get(k) not in (None, "", [], {})}


def _volumes(spec: dict) -> dict:
    blocks = [{"VolumeSpecification": device["VolumeSpecification"], "VolumesPerInstance": 1}
              for device in spec.get("EbsBlockDevices", [])]
    ebs = _pick(spec, "EbsOptimized")
    if blocks:
        ebs["EbsBlockDeviceConfigs"] = blocks
    return {"EbsConfiguration": ebs} if ebs else {}


def replacement(emr, cluster: dict, groups: list, fleets: list) -> dict:
    """Convert describe/list responses into RunJobFlow inputs, never copying historic steps."""
    attrs = cluster.get("Ec2InstanceAttributes", {})
    if not (cluster.get("ReleaseLabel") and cluster.get("ServiceRole") and attrs.get("IamInstanceProfile")
            and attrs.get("Ec2SubnetId") and (groups or fleets)):
        raise ValueError("Missing release, subnet, roles or instance capacity. Cannot reconstruct the cluster.")
    if cluster.get("KerberosAttributes") or cluster.get("PlacementGroups") or cluster.get("OutpostArn"):
        raise ValueError("This cluster's placement or authentication requires a reviewed launch template.")
    if (bool(groups) == bool(fleets) or
            sum(g.get("InstanceGroupType") == "MASTER" for g in groups) +
            sum(f.get("InstanceFleetType") == "MASTER" for f in fleets) != 1):
        raise ValueError("Cannot confirm one primary group or fleet on the original cluster.")
    instances = _pick(attrs, "Ec2SubnetId", "Ec2KeyName", "EmrManagedMasterSecurityGroup",
                      "EmrManagedSlaveSecurityGroup", "AdditionalMasterSecurityGroups",
                      "AdditionalSlaveSecurityGroups", "ServiceAccessSecurityGroup")
    instances.update(KeepJobFlowAliveWhenNoSteps=False, TerminationProtected=False)
    instances.update(_pick(cluster, "UnhealthyNodeReplacement"))
    if groups:
        configs = []
        for group in groups:
            if group.get("AutoScalingPolicy") or not group.get("RequestedInstanceCount"):
                raise ValueError("A scaling policy or missing group capacity requires a reviewed template.")
            configs.append({**_pick(group, "Name", "Market", "InstanceType", "CustomAmiId",
                                    "Configurations", "BidPrice"), **_volumes(group),
                            "InstanceRole": group["InstanceGroupType"],
                            "InstanceCount": group["RequestedInstanceCount"]})
        instances["InstanceGroups"] = configs
    else:
        configs = []
        for fleet in fleets:
            types = [{**_pick(spec, "InstanceType", "WeightedCapacity", "BidPrice", "Priority",
                              "BidPriceAsPercentageOfOnDemandPrice", "Configurations", "CustomAmiId"),
                      **_volumes(spec)} for spec in fleet.get("InstanceTypeSpecifications", [])]
            if not types or not (fleet.get("TargetOnDemandCapacity") or fleet.get("TargetSpotCapacity")):
                raise ValueError("Missing original fleet capacity or instance specifications.")
            configs.append({**_pick(fleet, "Name", "InstanceFleetType", "TargetOnDemandCapacity",
                                    "TargetSpotCapacity", "LaunchSpecifications", "ResizeSpecifications"),
                            "InstanceTypeConfigs": types})
        instances["InstanceFleets"] = configs
    cid = cluster["Id"]
    actions = [{"Name": a["Name"], "ScriptBootstrapAction": {"Path": a["ScriptPath"], "Args": a.get("Args", [])}}
               for page in emr.get_paginator("list_bootstrap_actions").paginate(ClusterId=cid)
               for a in page.get("BootstrapActions", [])]
    scaling = emr.get_managed_scaling_policy(ClusterId=cid).get("ManagedScalingPolicy")
    request = _pick(cluster, "ReleaseLabel", "ServiceRole", "LogUri", "LogEncryptionKmsKeyId",
                    "SecurityConfiguration", "AutoScalingRole", "CustomAmiId", "EbsRootVolumeSize",
                    "Configurations", "ScaleDownBehavior", "RepoUpgradeOnBoot", "EbsRootVolumeIops",
                    "EbsRootVolumeThroughput", "OSReleaseLabel", "MonitoringConfiguration")
    if scaling:
        request["ManagedScalingPolicy"] = scaling
    apps = [_pick(a, "Name", "Args", "AdditionalInfo") for a in cluster.get("Applications", [])]
    if not any(a.get("Name", "").lower() == "spark" for a in apps):
        raise ValueError("Cannot confirm Spark is installed on the reference cluster.")
    return {**request, "Applications": apps, "BootstrapActions": actions,
            "JobFlowRole": attrs["IamInstanceProfile"], "Instances": instances}


def original_submission(session, account: str, report: dict, region: str) -> tuple[dict, dict]:
    environments = load_config().environments_for(account, region)
    if not environments or (report["run"].get("details", {}).get("region") or region) != region:
        raise ValueError("Select the original account and region for this execution.")
    ref = report["run"]["ref"]
    cid, sid = ref["container_id"], ref.get("run_id")
    if ref["platform"] == "serverless" and sid:
        job = make_client(session, "emr-serverless").get_job_run(applicationId=cid, jobRunId=sid)["jobRun"]
        if job.get("applicationId") != cid or job.get("jobRunId") != sid:
            raise ValueError("Serverless returned a different application or job run.")
        if job.get("state") != "SUCCESS" or job.get("mode", "BATCH") != "BATCH":
            raise ValueError("Use a successful Serverless batch job as the reference.")
        driver = job.get("jobDriver", {}).get("sparkSubmit")
        if not driver or not driver.get("entryPoint", "").endswith(".jar"):
            raise ValueError("Serverless replay requires a Spark JAR entry point, not Hive or Python.")
        if not job.get("executionRole", "").startswith(f"arn:aws:iam::{account}:role/"):
            raise ValueError("Cannot confirm a Serverless execution role in the connected account.")
        # Parse for review only. StartJobRun receives the original string and argument array.
        try:
            options = shlex.split(driver.get("sparkSubmitParameters", ""))
        except ValueError:
            raise ValueError("Cannot parse the Serverless Spark submit parameters.") from None
        args = ["spark-submit", *options, driver["entryPoint"], *driver.get("entryPointArguments", [])]
        submission = _submission(args, environments)
        if submission["jar"] != driver["entryPoint"]:
            raise ValueError("Ambiguous Serverless Spark entry point.")
        return job, submission
    if ref["platform"] != "provisioned" or not sid or not sid.startswith("s-"):
        raise ValueError("Select an EMR step or a Serverless job run.")
    emr = make_client(session, "emr")
    step = emr.describe_step(ClusterId=cid, StepId=sid)["Step"]
    if step["Status"]["State"] != "COMPLETED":
        raise ValueError("Use a successfully completed Spark step as the reference.")
    return step, _submission(step.get("Config", {}).get("Args", []), environments)


def _cluster_plan(session, cid: str, blockers: list) -> tuple[dict, dict, str]:
    emr = make_client(session, "emr")
    cluster = emr.describe_cluster(ClusterId=cid)["Cluster"]
    fleet = cluster.get("InstanceCollectionType") == "INSTANCE_FLEET"
    operation = "list_instance_fleets" if fleet else "list_instance_groups"
    capacity = []
    pages = list(emr.get_paginator(operation).paginate(ClusterId=cid))
    for page in pages:
        for g in page.get("InstanceGroups", []):
            capacity.append({"role": g["InstanceGroupType"], "types": g["InstanceType"],
                             "count": g.get("RequestedInstanceCount"),
                             "target": f"{g.get('RequestedInstanceCount', '?')} {g.get('Market', 'unknown')} nodes"})
        for f in page.get("InstanceFleets", []):
            capacity.append({"role": f["InstanceFleetType"],
                             "types": ", ".join(t["InstanceType"] for t in f.get("InstanceTypeSpecifications", [])),
                             "target": f"{f.get('TargetOnDemandCapacity', 0)} on-demand / "
                                       f"{f.get('TargetSpotCapacity', 0)} spot units"})
    timeline = cluster.get("Status", {}).get("Timeline", {})
    start, end = timeline.get("CreationDateTime"), timeline.get("EndDateTime")
    hours = (end - start).total_seconds() / 3600 if start and end and end > start else None
    state = cluster.get("Status", {}).get("State")
    launch = {}
    mode = "blocked"
    if state == "WAITING" and cluster.get("StepConcurrencyLevel", 1) != 1:
        blockers.append("This cluster can run steps concurrently. Serial replay is required.")
    elif state == "WAITING":
        mode = "reuse"
    elif state in ("TERMINATED", "TERMINATED_WITH_ERRORS"):
        try:
            launch = replacement(emr, cluster, [g for p in pages for g in p.get("InstanceGroups", [])],
                                 [f for p in pages for f in p.get("InstanceFleets", [])])
            mode = "replace"
        except ValueError as exc:
            blockers.append(str(exc))
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in {"AccessDenied", "AccessDeniedException"}:
                raise
            blockers.append("Cannot inspect bootstrap or managed scaling. Check EMR read permissions.")
    else:
        blockers.append("Wait for the original cluster to be idle or terminated, then refresh.")
    return {"release": cluster.get("ReleaseLabel"), "state": state, "capacity": capacity, "hours": hours}, launch, mode


def _serverless_plan(session, cid: str, job: dict, blockers: list) -> tuple[dict, dict, dict]:
    app = make_client(session, "emr-serverless").get_application(applicationId=cid)["application"]
    if app.get("applicationId") != cid or app.get("type", "").upper() != "SPARK":
        raise ValueError("Cannot confirm the original Serverless Spark application.")
    if not app.get("releaseLabel") or app["releaseLabel"] != job.get("releaseLabel"):
        blockers.append("Serverless release differs from the baseline or is unknown.")
    state = app.get("state")
    if state != "STARTED" and not (state in {"STOPPED", "CREATED"} and
                                    app.get("autoStartConfiguration", {}).get("enabled")):
        blockers.append("Wait for the original application to start or enable auto-start in EMR Serverless.")
    if job.get("attempt", 1) > 1:
        blockers.append("Use a single-attempt baseline for a comparable Serverless replay.")
    launch = _pick(job, "configurationOverrides", "executionIamPolicy", "flexExecution")
    launch.update(applicationId=cid, executionRoleArn=job["executionRole"], mode="BATCH")
    tags = {k: v for k, v in job.get("tags", {}).items() if not k.lower().startswith("aws:")}
    if tags:
        launch["tags"] = tags
    if job.get("retryPolicy"):
        launch["retryPolicy"] = {"maxAttempts": 1}
    # Bind approval to application defaults, not volatile telemetry or the response timestamp.
    settings = _pick(app, "runtimeConfiguration", "monitoringConfiguration", "networkConfiguration",
                     "architecture", "imageConfiguration", "workerTypeSpecifications", "initialCapacity",
                     "maximumCapacity", "autoStartConfiguration", "autoStopConfiguration", "schedulerConfiguration",
                     "diskEncryptionConfiguration")
    target = {"release": app.get("releaseLabel"), "state": state, "capacity": [], "hours": None,
              "execution_role": job["executionRole"], "architecture": app.get("architecture"),
              "original_timeout": job.get("executionTimeoutMinutes")}
    return target, launch, settings


def experiment_preview(session, account: str, report: dict, region: str, *, execution: dict | None = None,
                       trial_id: str | None = None, controlled: bool = False) -> dict:
    step, submission = original_submission(session, account, report, region)
    ref = report["run"]["ref"]
    cid, sid = ref["container_id"], ref["run_id"]
    bucket, key = submission["jar"].removeprefix("s3://").split("/", 1)
    filename = key.rsplit("/", 1)[1]
    env = submission["environment"]
    serverless = ref["platform"] == "serverless"
    environment = next(e for e in load_config().environments_for(account, region) if e.name == env)
    fixture = environment.paired_fixture
    if controlled and (serverless or not fixture or filename != fixture.jar
                       or submission["main_class"] != fixture.main_class
                       or submission["parameters"].get("--env") != env):
        raise ValueError("The paired fixture requires a provisioned step matching this environment's "
                         "paired_fixture JAR, main class and --env.")
    blockers, warnings, omitted_runner_fields = [], [], []
    if serverless:
        target, launch, settings = _serverless_plan(session, cid, step, blockers)
        mode = "serverless"
        start = step.get("startedAt") or step.get("createdAt")
        baseline_s = step.get("totalExecutionDurationSeconds")
        config = [step["jobDriver"], step.get("createdAt"), settings]
    else:
        target, launch, mode = _cluster_plan(session, cid, blockers)
        # Replay the validated spark-submit argv, never the original Hadoop runner.
        runner = step["Config"]
        if runner.get("Jar") != "command-runner.jar":
            omitted_runner_fields.append("runner JAR")
        if runner.get("MainClass"):
            omitted_runner_fields.append("runner main class")
        if runner.get("Properties"):
            omitted_runner_fields.append("runner properties")
        timeline = step["Status"].get("Timeline", {})
        start, end = timeline.get("StartDateTime"), timeline.get("EndDateTime")
        baseline_s = (end - start).total_seconds() if start and end and end > start else None
        config = [step["Config"], step.get("ExecutionRoleArn")]
    metadata = {}
    try:
        obj = make_client(session, "s3").head_object(Bucket=bucket, Key=key, ExpectedBucketOwner=account)
        metadata = {k: obj[k] for k in ("VersionId", "LastModified", "ContentLength", "ETag") if k in obj}
        if start and obj.get("LastModified") and obj["LastModified"] > start:
            warnings.append("The shared JAR changed after this execution started. Recover the original build first.")
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {"403", "404", "AccessDenied", "NoSuchKey", "NotFound"}:
            raise
        warnings.append("Cannot inspect the shared JAR. Check the object and read access.")
    if controlled and submission["hidden_arguments"]:
        warnings.append("Additional application arguments are hidden. Check their effect before replay.")
    if controlled and "--context" in submission["parameters"]:
        blockers.append("The existing --context argument requires review before replay.")
    if not controlled and (not baseline_s or baseline_s < 0):
        blockers.append("Missing original execution duration.")
    if not metadata.get("ETag") or not metadata.get("LastModified") or not start:
        blockers.append("Missing JAR identity or original start time.")
    if execution is not None:
        execution.update(launch=launch, step=step, bucket=bucket, key=key)
    fingerprint = hashlib.sha256(json.dumps(
        [report["analysed_at"], cid, sid, mode, target, config, launch, metadata, region, account,
         controlled, baseline_s], sort_keys=True, default=str).encode()).hexdigest()
    prefix = f"s3://{bucket}/emrscope/experiments/{trial_id or uuid.uuid4().hex}"
    return {"submission": submission, "current_object": metadata, "warnings": warnings,
            "omitted_runner_fields": omitted_runner_fields,
            "production": environment.production, "controlled": controlled, "baseline_s": baseline_s,
            "fingerprint": fingerprint, "mode": mode, "blockers": blockers,
            "replacement": {"subnet": launch.get("Instances", {}).get("Ec2SubnetId"),
                            "bootstrap_count": len(launch.get("BootstrapActions", [])),
                            "managed_scaling": bool(launch.get("ManagedScalingPolicy")),
                            "instance_profile": launch.get("JobFlowRole"), "service_role": launch.get("ServiceRole")},
            "cluster": {"id": cid, "step": sid, "region": region, **target},
            "runs": [{"variant": name, "jar": f"{prefix}/{name}/{filename}"}
                     for name in ("baseline", "candidate")]}
