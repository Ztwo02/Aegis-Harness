# Contributing to Aegis Harness

Bug reports, documentation improvements, narrowly scoped tool adapters, and reliability regression cases are welcome.

## Before opening a pull request

- Use the [issue forms](https://github.com/Ztwo02/Aegis-Harness/issues/new/choose) for public bugs and proposals. See the [security policy](SECURITY.md) for private reports.
- For a substantial change to approval, recovery, tool permissions, or the public API, open an issue with the use case and expected behavior so maintainers can review the scope.
- Use demo or synthetic data in examples, logs, and tests. Read the [code of conduct](CODE_OF_CONDUCT.md) before participating.

## Set up a local checkout

Fork the repository, clone your fork, and run these commands from the repo root.

```sh
uv python install 3.11
uv sync --locked
uv run ruff check src demos evals tests
uv run mypy
uv run pytest tests/unit
```

When changing the execution log, checkpointing, or reconciliation behavior, run the subprocess recovery suite.

```sh
uv run pytest tests/chaos/test_crash_recovery.py
```

When changing phase permissions, approval, tool behavior, or evaluation fixtures, run the offline gate.

```sh
uv run python -m evals.runner --mode fixture --min-pass-rate 1.0 --report traces/eval.md
```

## Prepare the pull request

Explain the use case, what changed, and how you verified it. For changes to write tools, describe the dry-run behavior, target and row bounds, idempotency, and how interrupted writes are reconciled. Update both READMEs when changing shared commands or user-facing behavior. Keep each pull request focused and use scrubbed excerpts if a trace helps explain the result.

Project contributions are licensed under the repository's [MIT License](LICENSE).
