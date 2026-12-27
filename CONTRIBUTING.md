# Contributing

## Setup

```bash
uv sync --group dev
cd frontend && npm ci
```

## Before opening a pull request

```bash
uv run pytest -q
cd frontend && npm test -- --run && npm run build
```

- Tests must not call AWS, GitHub or an AI provider. Fake the client.
- Use synthetic account IDs, bucket names and job names. Never commit real logs, event logs or credentials.
- Anything that sends run data off the machine needs explicit consent in the dashboard.
- Anything that writes to AWS or GitHub needs its own confirmation and must be off unless the user asks.
- Keep organisation-specific values in `emrscope.yaml`, not in code.
