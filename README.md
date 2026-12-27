# EMRScope

EMRScope analyses Apache Spark runs on Amazon EMR on EC2 and EMR Serverless. It collects run metadata, logs, Spark event logs, and selected metrics, then reports efficiency, configuration, skew, shuffle, failure, and cost findings in a terminal report and local dashboard.

## Prerequisites

- Python 3.11 or newer
- [uv](https://docs.astral.sh/uv/)
- AWS CLI configured with credentials or an AWS SSO profile
- Node.js only when developing or rebuilding the dashboard

AWS credentials are resolved through the standard boto3 credential chain. EMRScope never accepts access keys as command-line options.

For SSO, configure and authenticate a profile:

```bash
aws configure sso --profile my-profile
aws sso login --profile my-profile
```

The required permissions can be printed with:

```bash
uv run emrscope iam-policy
```

Most access is read-only. The persistent-application-UI fallback for older EMR on EC2 logs may create a short-lived AWS UI resource when no S3 event log is available.

## Install and run

From a source checkout:

```bash
uv sync --group dev
uv run emrscope --help
```

List recent provisioned and Serverless runs:

```bash
uv run emrscope runs list --profile my-profile --region eu-central-1 --since 7d
```

Analyse a run. References use either `<cluster-id>/<step-id>`, `<cluster-id>/<application-id>`, or `<serverless-app-id>/<job-run-id>`:

```bash
uv run emrscope analyze <run-reference> --profile my-profile --region eu-central-1
```

You can instead analyse the newest run matching a name pattern:

```bash
uv run emrscope analyze --latest --name 'daily-etl' --platform provisioned --since 24h \
  --profile my-profile --region eu-central-1
```

Use `--json` for machine-readable output, and `--refresh` to re-download event logs instead of using the local cache.

Before an analysis, verify that a run has enough logging configured for deep Spark analysis:

```bash
uv run emrscope doctor <run-reference> --profile my-profile --region eu-central-1
```

Create an editable local threshold configuration when needed:

```bash
uv run emrscope config init
```

This creates `emrscope.yaml` in the current directory. EMRScope otherwise uses `$EMRSCOPE_HOME/config.yaml` (default: `~/.emrscope/config.yaml`) and then its built-in defaults. Analysis caches and local results are kept under `$EMRSCOPE_HOME` (default: `~/.emrscope`).

## GitHub source access

Source-code features (source links, pinned commits, reviewed changes) read repositories through the GitHub CLI, using the account you are signed in with. EMRScope stores no GitHub tokens. Sign in with `gh auth login` and, for organisations that use SAML SSO, authorise the token for that organisation.

Enable source features in `emrscope.yaml`:

```yaml
source:
  owner: your-org-or-user      # required for any source feature; reads are limited to this owner
  pull_requests: false         # set true to allow creating draft PRs from a reviewed change
```

Without `owner`, source features return an error. Creating a draft PR also needs `pull_requests: true` and a separate confirmation in the dashboard. Nothing is pushed to the default branch.

## AI diagnosis (optional)

Analysis works without AI. The dashboard's chat, proposals and experiment assessment send run evidence (metrics, and, only after you tick the box, log traces or source excerpts) to one provider:

| `ai.provider` | Install | Sign in |
| --- | --- | --- |
| `anthropic` (Claude API) | `uv sync --extra anthropic` | `ant auth login`, or set `ANTHROPIC_API_KEY` ([ant CLI](https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart)) |
| `copilot` (GitHub Copilot) | `uv sync --extra copilot` | your Copilot sign-in |
| `none` | | AI features off |

```yaml
ai:
  provider: anthropic
  model: claude-opus-5-6   # optional; this is the Claude default
```

If `provider` is unset, Copilot is used when installed, otherwise the Claude API when installed. Set it explicitly to control where data goes. Keys are never read from the config file. The default Claude model requires 30-day data retention on your API organisation. Requests use server-side refusal fallbacks, so a declined request may be answered by another Claude model; the usage line shows which one.

## Your environments (optional)

EMRScope reads log locations from the cluster or application. Describe your accounts only if you need fallback log roots, production flags, or replay. Run `uv run emrscope config init` for a commented template covering `environments`, `tags`, `source` and `build`.

Verification builds run Maven either locally or offline in Docker. A build executes the repository's code and plugins: a local build runs with your user account, including access to files such as `~/.aws`, so only use it for repositories you trust. The Docker build has no network and mounts only the temporary checkout. For Docker, provide an image with Maven and your dependencies already cached and name it in `build.docker_image` (default `emrscope-build:local`).

## Dashboard workflow

Start the local dashboard:

```bash
uv run emrscope ui --port 8765
```

Open `http://127.0.0.1:8765`. Choose an AWS profile and region, browse runs, select a run, and start analysis. The dashboard stays bound to loopback only. Use `--no-browser` when running without a desktop browser.

## Development

Run the Python test suite:

```bash
uv run pytest -q
```

Run the dashboard tests and build it:

```bash
cd frontend
npm ci
npm test -- --run
npm run build
```

To produce a distributable wheel that includes the built dashboard:

```bash
make dist
```
