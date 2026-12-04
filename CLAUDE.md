# Working rules for this repository

Read `docs/PLAN.md` first. It has the architecture, data model and stages.

## Communication

- Talk to Andrei in Russian.
- Everything in the repo is in English: code, comments, docs, commit messages.

## Workflow

1. Before each stage (or any non-trivial change), write a short plan in chat:
   files to add or change, key decisions, how to check the result.
2. Wait for Andrei's "ok". No code changes without it.
3. Implement, run it, show the result and the exact commands to reproduce it.
4. Commit in small logical steps. Push only when Andrei asks.

This is also a learning project. Andrei comes from Java/.NET and must be able to
explain every line in an interview. When a Python idiom shows up for the first
time (asyncio tasks and cancellation, context managers, typing.Protocol,
dataclasses vs Pydantic, generators, etc.), explain it in 2-3 sentences in chat
and compare it with the Java/C# equivalent. Do not put these explanations in code.

## Tests

Every stage is test-first: agree on the plan, write the unit tests, wait for
Andrei to review them, then implement. Do not edit approved tests without asking.
SQL that cannot be checked without a database gets a few tests against the compose
Postgres, in a separate `_test` database; they are skipped when it is not running.
Functional, e2e and load tests plus CI come in stage 6.
Keep the code testable: pure functions for parsing, aggregation and rules,
I/O at the edges, dependencies passed in.

## Comments and commit messages: write like a human engineer

Code comments:
- Explain why, not what. If the code is clear, no comment.
- Short plain English. Lowercase start is fine.
- No `NOTE:`, `IMPORTANT:`, `TODO(claude)`, emoji, banners or `# --- section ---` dividers.
- No mentions of Claude, AI, "as requested", plan stages or chat context.
- Docstrings only where they add something: public functions with non-obvious
  behaviour. Do not restate the function name.

Good:
```python
# offsets are committed only after the bar is flushed, so a crash replays the open minute
```
Bad:
```python
# IMPORTANT: Commit offsets here (Stage 2 requirement) — this ensures idempotency!
```

Commit messages:
- Imperative subject, up to 72 chars: `Add Bybit trade stream ingestor`.
- Optional body (after a blank line) explaining why, wrapped at 72.
- Author is Andrei. No `Co-Authored-By`, `Claude-Session`, "Generated with" or any
  other AI trailers. No emoji.
- The same rules apply to PR titles and descriptions.

## Code conventions

- Python 3.12, `uv` for dependencies and running, `ruff` for lint and format, `mypy`.
- Type hints everywhere. Async I/O in services.
- Pydantic v2 for events and settings. Settings come from env / `.env`.
- SQLAlchemy 2 (async, Core-style queries) + asyncpg, Alembic for migrations.
- Structured JSON logs (structlog).
- Every new dependency: say in chat why it is needed.

## Environment

- Andrei works on Windows with Docker Desktop and IntelliJ IDEA.
  Commands must work in PowerShell. Prefer `uv run python -m ...` and small Python
  scripts over bash scripts or Makefiles.
- Never read, print or commit `.env`. Andrei fills secrets himself.
  Keep `.env.example` up to date instead.
