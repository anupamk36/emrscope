# EMRScope

EMRScope tells you why an Apache Spark run on Amazon EMR was slow, expensive or failed. It works with **EMR on EC2** and **EMR Serverless**.

It reads a run's metadata, logs, Spark event log and metrics, then reports on efficiency, configuration, skew, shuffle, failures and estimated cost, in your terminal or in a local web dashboard. It runs on your machine. There is no hosted service.

- [Quick start](#quick-start)
- [AWS setup](#aws-setup)
- [Using the command line](#using-the-command-line)
- [Using the dashboard](#using-the-dashboard)
- [Optional: AI diagnosis](#optional-ai-diagnosis)
- [Optional: GitHub source access](#optional-github-source-access)
- [Configuration](#configuration)
- [Optional: replaying a change on EMR](#optional-replaying-a-change-on-emr)
- [Data and security](#data-and-security)
- [Troubleshooting](#troubleshooting)
- [Development](#development)

## Quick start

### 1. Install the tools

| Tool | Version | Needed for | Check |
| --- | --- | --- | --- |
| [Git](https://git-scm.com/) | any | downloading EMRScope | `git --version` |
| [uv](https://docs.astral.sh/uv/getting-started/installation/) | recent | Python and dependencies | `uv --version` |
| [Node.js](https://nodejs.org/) | 20.19+, 22.12+ or 24+ | building the dashboard | `node --version` |
| [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) | v2 | signing in to AWS | `aws --version` |

You need Python 3.11 or newer. uv downloads a suitable version if you do not have one. EMRScope is developed on macOS; Linux is expected to work; Windows is not tested.

### 2. Download and install

```bash
git clone https://github.com/anupamk36/emrscope.git
cd emrscope
uv sync
```

### 3. Build the dashboard

The built dashboard is not stored in Git, so build it once after cloning and again after each update. Skip this step if you only want the command line.

```bash
make ui-build
```

Without `make`:

```bash
cd frontend
npm ci
npm run build
cd ..
```

### 4. Sign in to AWS

```bash
aws configure sso --profile my-profile   # first time only
aws sso login --profile my-profile
```

If you do not use SSO, any profile that boto3 can read works.

### 5. Look at your runs

```bash
uv run emrscope runs list --profile my-profile --region us-east-1
uv run emrscope analyze <run-reference> --profile my-profile --region us-east-1
```

Or open the dashboard:

```bash
uv run emrscope ui
```

No configuration file, AI account or GitHub access is needed for any of the above.

## AWS setup

### Permissions

Print the IAM policy EMRScope needs and attach it to the role or user you sign in with:

```bash
uv run emrscope iam-policy
```

Every action is read-only except `elasticmapreduce:CreatePersistentAppUI`. EMRScope uses it only when an EMR on EC2 run has no event log on S3: it creates a short-lived Spark history UI to download the log. You can remove that statement if your event logs are always on S3.

### Logging

The detail EMRScope can report depends on what your jobs log. Turn these on before you run a job:

| Platform | Setting |
| --- | --- |
| EMR on EC2 | Set the cluster's `LogUri` (`--log-uri s3://<bucket>/emr-logs/`). |
| EMR on EC2 | Set `spark.eventLog.dir` and `spark.history.fs.logDirectory` to `s3://<bucket>/sparklogs/`. |
| EMR Serverless | Set `monitoringConfiguration.s3MonitoringConfiguration.logUri`. |
| EMR Serverless | Keep managed persistence enabled (the AWS default). |

Check any run:

```bash
uv run emrscope doctor <run-reference> --profile my-profile --region us-east-1
```

Each failed check prints how to fix it. Without S3 event logs, an EMR on EC2 run can only be analysed in depth for about 30 days after its cluster ends.

## Using the command line

| Command | What it does |
| --- | --- |
| `emrscope runs list` | List recent runs, newest first. |
| `emrscope analyze` | Analyse one run. |
| `emrscope doctor` | Check a run's logging settings. |
| `emrscope ui` | Start the dashboard. |
| `emrscope config init` | Write a commented `emrscope.yaml`. |
| `emrscope iam-policy` | Print the required IAM policy. |

Prefix each with `uv run`, and add `--help` to see all options.

`--profile` defaults to the `AWS_PROFILE` environment variable, and `--region` to the profile's region.

### Run references

`runs list` shows the reference for each run. It takes one of these forms:

- `<cluster-id>/<step-id>`
- `<cluster-id>/<application-id>`
- `<serverless-application-id>/<job-run-id>`

### Examples

```bash
# Runs from the last two days whose name matches a regular expression
uv run emrscope runs list --since 48h --name 'daily-etl'

# Only EMR Serverless
uv run emrscope runs list --platform serverless

# The newest matching run
uv run emrscope analyze --latest --name 'daily-etl' --since 24h

# Machine-readable output, re-downloading the event log
uv run emrscope analyze <run-reference> --json --refresh
```

### Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Success. |
| 1 | Error, including a failed `doctor` check. |
| 2 | AWS credentials missing, expired or denied, or wrong command usage. |
| 3 | Run not found. |

## Using the dashboard

```bash
uv run emrscope ui --port 8765
```

It opens `http://127.0.0.1:8765` and listens on your machine only. Add `--no-browser` to stop it opening a browser.

The dashboard asks you to **paste temporary AWS credentials** (access key, secret key and session token). They are kept in memory for up to one hour and are never written to disk. To get a block you can paste:

- **From an AWS profile:**

  ```bash
  aws configure export-credentials --profile my-profile --format env
  ```

- **From the AWS access portal:** choose your account, then **Access keys**, and copy the environment variable block.

Then give the environment a name, pick a region, choose a run and start the analysis. You can connect several accounts at once.

## Optional: AI diagnosis

Analysis works without AI. With a provider set up, the dashboard can also answer questions about a run, propose code changes and assess experiments.

| Provider | Install | Sign in |
| --- | --- | --- |
| Claude API | `uv sync --extra anthropic` | `ant auth login`, or set `ANTHROPIC_API_KEY` ([ant CLI](https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart)) |
| GitHub Copilot | `uv sync --extra copilot` | your GitHub Copilot sign-in |

Choose the provider in `emrscope.yaml`:

```yaml
ai:
  provider: anthropic       # anthropic, copilot or none
  model: claude-opus-5-6    # optional; this is the Claude default
```

If `provider` is not set, EMRScope uses Copilot when it is installed, otherwise the Claude API when it is installed. Set it explicitly to control where your data goes, or use `none` to turn AI off.

Notes for the Claude API:

- Usage is billed to your API account.
- The default model requires 30-day data retention on your API organisation.
- Refusal fallbacks are on, so another Claude model may answer a declined request. The usage line shows which model replied.

## Optional: GitHub source access

This links slow stages to the code that ran them. EMRScope uses the [GitHub CLI](https://cli.github.com/) (2.48 or newer) and your existing sign-in. It stores no GitHub tokens.

```bash
gh auth login
```

For organisations with SAML single sign-on, also authorise the token for the organisation.

```yaml
source:
  owner: your-org-or-user      # required; EMRScope only reads repositories of this owner
  repo_template: "{name}"      # how a job name maps to a repository, e.g. "app-{name}"
  pull_requests: false         # true allows draft pull requests from a reviewed change
```

The suggested repository is only a starting point: you can search the owner's repositories and pick another. Creating a draft pull request also needs a separate confirmation in the dashboard. Nothing is pushed to the default branch.

## Configuration

Create a commented template:

```bash
uv run emrscope config init
```

EMRScope reads `./emrscope.yaml`, otherwise `$EMRSCOPE_HOME/config.yaml` (default `~/.emrscope/config.yaml`), otherwise its built-in defaults. Only one file is used.

| Section | Purpose |
| --- | --- |
| `thresholds` | When a finding is raised, such as the skew ratio or GC ratio. |
| `job_name_normalize` | Regular expressions removed from job names before runs are compared. |
| `source` | GitHub access (above). |
| `ai` | AI provider and model (above). |
| `tags` | EMR resource tag keys for a job's name and deployed version. Defaults: `app_component`, `app_version`. |
| `environments` | Your accounts and regions (below). |
| `build` | Docker image for offline verification builds. |

### Environments

EMRScope reads log locations from the cluster or application, so most users can skip this. Add environments if you need fallback log locations, to mark an account as production, or to replay changes.

```yaml
environments:
  - name: prod
    account: "123456789012"     # keep the quotes
    region: us-east-1
    production: true
    log_roots:
      provisioned: ["s3://my-logs/emr/"]
      serverless: ["s3://my-logs/serverless/"]
    jar_root: "s3://my-artifacts/jars/"   # only for replay
```

## Optional: replaying a change on EMR

For Scala or Java Spark jobs built with Maven, the dashboard can build a proposed change and run it on EMR to compare it with the original. **This creates AWS resources and costs money.** Every submission needs your confirmation.

You need:

- GitHub source access and an AI provider (above).
- An `environments` entry whose `jar_root` contains the job's JAR.
- Write permissions beyond the printed IAM policy, depending on the platform: `elasticmapreduce:RunJobFlow` or `AddJobFlowSteps`, or `emr-serverless:StartJobRun`, plus `iam:PassRole` for the job's roles and `s3:PutObject` on the artifact bucket.

Builds run either locally or offline in Docker. **A build executes the repository's code and plugins.** A local build runs as your user and can read files such as `~/.aws`, so use it only for repositories you trust. The Docker build has no network and mounts only a temporary checkout; give it an image with Maven and your dependencies cached, and name it in `build.docker_image` (default `emrscope-build:local`).

## Data and security

- Downloaded event logs and results stay in `~/.emrscope` (or `$EMRSCOPE_HOME`). Delete that folder to remove them. Treat it as sensitive: logs can contain data from your jobs.
- AWS access keys are never accepted as command-line options or read from the configuration file.
- Nothing is sent to an AI provider unless you ask in the dashboard. Error traces and source code are included only after you tick the matching box. Secrets are redacted on a best-effort basis, so preview the evidence if in doubt.
- The dashboard listens on `127.0.0.1` only. Do not expose it through a proxy or tunnel.

## Troubleshooting

| Problem | Fix |
| --- | --- |
| `UI not built` | Run `make ui-build` (step 3). |
| Exit code 2, or credentials expired | Run `aws sso login --profile my-profile`. In the dashboard, paste fresh credentials. |
| No runs listed | Check `--region`, and look further back with `--since 30d`. |
| Report is marked **Partial** | The Spark event log could not be read. Run `emrscope doctor` on the run. |
| No cost estimate | Grant `pricing:GetProducts`. |
| `GitHub CLI is not signed in` | Run `gh auth login`. |
| GitHub refuses access | Authorise your token for the organisation (SAML), or run `gh auth refresh`. |
| `AI features are off` | Install a provider and set `ai.provider`. |
| `No Claude credentials` | Run `ant auth login` or set `ANTHROPIC_API_KEY`, then restart the dashboard. |
| An installed provider disappeared | `uv sync` removes extras you do not name. Run it again with `--extra anthropic` or `--extra copilot`. |

## Development

```bash
uv sync --group dev
uv run pytest -q

cd frontend
npm ci
npm test -- --run
npm run build
```

`npm run dev` serves the dashboard with live reload and forwards API calls to `emrscope ui` on port 8765.

To build a wheel that includes the dashboard:

```bash
make dist
```

See [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request.
