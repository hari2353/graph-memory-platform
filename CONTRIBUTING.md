# Contributing

Small, tested changes welcome.

## Setup

```bash
uv sync --extra dev   # or: uv sync --group dev
```

## Before opening a PR

```bash
uv run pytest -q
uv run ruff check .    # if configured in this repo
```

Keep PRs focused on one change; update the README if behaviour changes.
