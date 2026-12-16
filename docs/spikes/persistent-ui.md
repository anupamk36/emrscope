# Spike: downloading event logs through the EMR persistent app UI

The spike ran on 2026-12-16 against intdev, account 923082245323, region eu-central-1. It used exported temporary credentials through the default boto3 chain, and the user approved the `CreatePersistentAppUI` call. The script is at `spikes/persistent_ui_spike.py`.

## Provisioned (EMR on EC2): works

Target: the failed step's cluster `j-04103421TRFNA1HWDLRD`. It had terminated a few hours earlier, and its event logs were on HDFS only.

| Step | Result | Time |
|---|---|---|
| `describe_cluster` → `ClusterArn` | ok | |
| `create_persistent_app_ui(TargetResourceArn=arn)` | returns `PersistentAppUIId` | 1.2 s |
| poll `describe_persistent_app_ui` until `PersistentAppUIStatus == "ATTACHED"` | ATTACHED | 24.5 s |
| `get_persistent_app_ui_presigned_url(PersistentAppUIType="SHS")` | URL path starts with `/shs/` | |
| GET the presigned URL with a `requests.Session` | 200; sets session cookies used by the next calls | |
| GET `/shs/api/v1/applications` | 200 JSON, one app `application_1797386019755_0001` | 2.2 s |
| GET `/api/v1/applications` (without `/shs`) | 404 | |
| GET `/shs/api/v1/applications/<appId>/logs` | 200 `application/octet-stream`, a 13.7 MB zip | 50 s |
| **Total** | | **79 s** |

**Zip contents:** one uncompressed file named `application_<id>` (249.6 MB). It is a single event-log file, not a rolling directory.

**Parser:** emrscope's existing reader and loader read it unchanged in 0.8 s: 69,383 events, `complete=True`, Spark 3.5.6-amzn-2, 0 malformed lines, 0 bad events.

**Deep rules on the recovered log:**
- R006: 1 executor × 4 slots against 2,000-task stages.
- C006.
- **F002: stage 250 sent 1.9 GB of results to the driver from 200 tasks.** This matches the `maxResultSize` failure.
- R001: peak heap was 6.2 GiB of 20 GiB.
- S007: small output files.
- Q004: JSON input.
- S004.

A reduced analysis can't produce any of these.

**IAM actions needed:**
- `elasticmapreduce:CreatePersistentAppUI`
- `elasticmapreduce:DescribePersistentAppUI`
- `elasticmapreduce:GetPersistentAppUIPresignedURL`
- `elasticmapreduce:DescribeCluster`

The UI resource is created in the user's account and expires on its own. AWS keeps the logs available for about 30 days after the cluster terminates.

**Auth handling:**
- The presigned URL is a short-lived credential. Never log or store it; the spike prints only status codes.
- Keep the cookie jar inside one `requests.Session`.
- The zip streams as `application/octet-stream`. Stream it to disk, not memory: the uncompressed size is 18× the zip.

## Serverless: not needed, and refused for older runs

`get_dashboard_for_job_run` for `00g1vdnu4chb0n15/00gabfevkh3akg17` returned `ValidationException: PersistentAppUI cannot be created for jobs that started 30 or more days ago.`

Serverless already writes event logs to S3 through `monitoringConfiguration`, so the S3 path stays primary. The dashboard fallback is only useful for runs younger than 30 days that have no S3 logging, so it is deferred.

## Decision for Task 9b

Implement the provisioned fallback:
1. Create the UI, or reuse an existing one found with `describe_persistent_app_ui` / the list call.
2. Poll until ATTACHED, with a 120 s timeout.
3. Fetch the presigned URL.
4. Open a session and GET `/shs/api/v1/applications`.
5. Pick the YARN app id that matches the step.
6. Stream `/shs/api/v1/applications/<id>/logs` to `cache_dir/eventlog/<id>.zip`, then unzip it.
7. Hand the result to the existing loader.

Progress is reported per phase. Set `PERSISTENT_UI_ENABLED = True`, and put the three persistent-UI IAM actions back in the policy.
