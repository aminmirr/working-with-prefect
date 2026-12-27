---
name: working-with-prefect
description: Use when writing, testing, running or debugging Python code that imports prefect (flows, tasks, a command-line main() or argparse options that start a flow, environment variables or paths a flow needs, pytest tests of flows, conftest, Prefect server or dashboard, PREFECT_HOME, prefect.db, run logs, reports, telemetry on an offline machine, final run state, cache_policy), or when a Prefect run or test prints "Logging error", "I/O operation on closed file", {"detail":"Not Found"}, "database or disk is full", "Starting temporary server", "EventsWorker - Still processing items", "Failed to send telemetry", or a ConnectionResetError at exit.
license: MIT
---

# Working with Prefect

## Overview

Prefect has a documented mechanism for almost every point where code touches it:
tests, server, logs, reports, final state, caching, telemetry. Each one replaces
glue code you might otherwise write yourself. This skill lists them for Prefect 3.x.

**Core rule:** before writing code at a Prefect touchpoint, name the documented
mechanism for it. Write your own code only where the docs have none, and say so.

## First: version and docs

1. Read the Prefect version the project pins (`requirements*.txt`, `pyproject.toml`,
   or `python -c "import prefect; print(prefect.__version__)"` in its venv).
2. For anything this skill does not cover, read the docs for that version:
   - Context7: library id `/prefecthq/prefect`, pass `version`.
   - If Context7 is missing or asks for authorization: fetch
     `https://docs.prefect.io/v3/...` (the pages named in Sources below).
   - If neither works: say plainly that you have not read the docs, and mark
     every setting name you give as unchecked.
3. Check a setting's real value: `prefect config view --show-defaults`, or in Python
   `prefect.settings.get_current_settings()`.

## Touchpoints

When the code does this, use this. Details are in the sections below.

| The code needs to... | Documented mechanism |
|---|---|
| be started by a person from a terminal | the `main()` recipe in "Command-line entry point" |
| run flows in pytest | session-scoped autouse fixture with `prefect_test_harness()` in `conftest.py` |
| unit-test a task or flow body without the engine | `my_task.fn(...)` inside `disable_run_logger()` |
| show runs in a dashboard | `prefect server start` and `PREFECT_API_URL` pointing at it |
| keep `prefect.db` off a full disk or from growing | `PREFECT_HOME`; vacuum service `PREFECT_SERVER_SERVICES_DB_VACUUM_*` |
| log from a flow or task | `get_run_logger()`; `log_prints=True` for `print` |
| end a run as failed with a message and no traceback | return `prefect.states.Failed(message=...)` from the flow |
| let the caller get the state instead of an exception | call the flow with `return_state=True` |
| leave a report a person reads later | `create_markdown_artifact` / `create_table_artifact` with a `key` |
| pass a DB connection or other unhashable value into a task | `@task(cache_policy=NO_CACHE)` |
| run on a machine with no internet | `PREFECT_SERVER_ANALYTICS_ENABLED=false` and `DO_NOT_TRACK=1` |

## Command-line entry point

Every flow that a person starts from a terminal gets this, whether or not the request
mentions the terminal, typos or errors. A person will mistype an option, forget an
environment variable, or pass a value in the wrong format. Anything checked inside the
flow or a task is checked only after Prefect has started its temporary server: the
person gets ERROR lines, a traceback or a failed run, and steps before the check may
already have done work. Checked in `main()`, the same mistake costs one line and nothing runs.

`main()` is these parts, in this order:

1. **Parse.** One `argparse` parser. A fixed set of names: `choices=` (with `metavar=`
   to keep the usage line short). A value with a format or range: `type=` with a small
   function that raises `argparse.ArgumentTypeError`. Every option a value can be derived
   for gets a default; derive it (for example the previous month from the month given).
2. **Check the environment.** Every environment variable, folder, file and connection
   setting the run will need, before the flow call. On a problem: `ap.error("...")`
   (one line, exit code 2), naming what is missing and how to set it.
3. **Run.** `state = my_flow(..., return_state=True)`.
4. **Close.** A short summary at the end: the outcome, what failed, and the exact command
   to type next. Then `sys.exit(1 if state.is_failed() else 0)`.

Keep the command surface small: one entry command, few options, names that read like
the task. Each extra option or form of the command is one more way to type it wrong.
Give a `--list` when an option takes names the person cannot guess.

```python
def jalali_month(text: str) -> int:
    ym = int(text) if text.isdigit() else 0
    if not (140001 <= ym <= 149912 and 1 <= ym % 100 <= 12):
        raise argparse.ArgumentTypeError(f"not a Jalali month YYYYMM: {text!r}")
    return ym


def main(argv=None):
    ap = argparse.ArgumentParser(description="monthly ETL")
    ap.add_argument("--month", type=jalali_month, required=True, help="Jalali month YYYYMM")
    ap.add_argument("--start-from", choices=STEPS, metavar="STEP", help="resume here (see --list)")
    ap.add_argument("--list", action="store_true", help="print the step names and exit")
    a = ap.parse_args(argv)
    if a.list:
        print("\n".join(STEPS))
        return
    out = os.environ.get("ETL_OUT", "").strip()
    if not out:   # checked here, not in a task: no server start, no half-done run
        ap.error("ETL_OUT is not set: setx ETL_OUT <folder>, then open a new terminal")
    state = monthly(a.month, a.start_from, out, return_state=True)
    sys.exit(1 if state.is_failed() else 0)
```

- The flow may keep its own checks (or `Literal` type hints) for callers that skip
  `main()`, such as tests or deployments. They do not replace step 1 and 2: Prefect's
  parameter validation also runs after the temporary server starts (seen on 3.9.8:
  ERROR log, `ParameterTypeError`, failed run).
- Pass what `main()` checked into the flow as parameters (`out` above), so the flow
  does not read the environment a second time.
- A mistyped name gets a "did you mean" hint. Which form depends on the lowest Python
  that will run the flow. Read `requires-python` in `pyproject.toml` and, when you can,
  `python --version` of the venv that runs it. If the two differ, use the lower one.
  If neither tells you, assume below 3.14.
  - 3.14 or later: `ArgumentParser(suggest_on_error=True)`. It is a new parameter and
    raises `TypeError` on older Pythons.
  - below 3.14: drop `choices` and use a `type=` function that checks membership and
    raises `argparse.ArgumentTypeError` with `difflib.get_close_matches(text, STEPS, n=1)`
    in the message, for example `unknown step 'load_ordres', did you mean 'load_orders'? (see --list)`.
  - Say in the report which Python you found and which form you used.

## Tests: `prefect_test_harness` in conftest.py

Calling a flow in a test without the harness makes Prefect start its temporary
server at the first flow call and stop it at interpreter exit. By then pytest has
closed its output, so every green run ends with `--- Logging error ---` /
`ValueError: I/O operation on closed file` and a "Stopping temporary server"
message. The tests also write runs into the real `~/.prefect/prefect.db`.

```python
# tests/conftest.py
import pytest
from prefect.testing.utilities import prefect_test_harness


@pytest.fixture(autouse=True, scope="session")
def prefect_test_fixture():
    with prefect_test_harness():   # temporary SQLite db + API server, stopped inside the session
        yield
```

- One harness per session, not per test: each start takes seconds.
- The harness sets `PREFECT_API_URL` and the database URL only for the session.
- A flow that raises still raises in the test (`pytest.raises`). A flow that returns
  `Failed(...)` raises `prefect.exceptions.FailedRun` when called directly, unless you call
  it with `return_state=True`.
- Use the harness from a pytest fixture. In a plain script on Windows, the cleanup at
  process exit printed `PermissionError: [WinError 32] ... prefect-test.db` (seen on 3.9.8).
- This applies when you **add** a test to an existing test file just as much as when
  you write new tests: if the folder's `conftest.py` has no harness, add it.

## Server and dashboard

- With no `PREFECT_API_URL`, each run starts a **temporary** server ("Starting temporary
  server on http://127.0.0.1:<port>"). It is API only: opening it in a browser shows
  `{"detail":"Not Found"}`. It stops when the run ends.
- Dashboard: run `prefect server start` in its own terminal (UI at `http://127.0.0.1:4200`),
  and point the flow process at it: `prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api`
  (profile) or the environment variable `PREFECT_API_URL`.

## "EventsWorker - Still processing items" at exit

- `EventsWorker` is the client thread that sends state-change events to the API. At
  process exit it drains its queue and logs this WARNING (every 4 s) while items remain.
  Source: `prefect/_internal/concurrency/services.py`.
- With the **temporary** server, most run history is lost: the server stops before it
  has stored what it received. Measured on 3.9.8, Windows, a 20-task flow, 3 runs:
  2 to 5 of 20 task runs in `prefect.db`. "A few last events" understates it.
- With a **dedicated** server (`prefect server start` + `PREFECT_API_URL`) the warning
  still appears, and nothing is lost: 60 of 60 task runs, 3 states each. The warning
  alone is not a sign of loss.
- The flow's own work, its final state and the exit code are not affected.
- So: if run history or the dashboard matters, the answer is a dedicated server, not a
  logging filter. To check a claim about loss, count rows in `task_run` and
  `task_run_state` in `<PREFECT_HOME>/prefect.db` after the run; do not judge from the log.

## Database: location, disk full, old runs

- SQLite by default, at `<PREFECT_HOME>/prefect.db`. `PREFECT_HOME` defaults to `~/.prefect`.
  To move it off a full drive, set `PREFECT_HOME`. The database URL setting is
  `PREFECT_SERVER_DATABASE_CONNECTION_URL`.
- "database or disk is full" while posting logs is the drive under `PREFECT_HOME`. The
  flow's own work is not affected; only the run history and logs are lost.
- Old runs are not deleted unless the **vacuum service** is told to. By default only
  events are cleaned:
  - `PREFECT_SERVER_SERVICES_DB_VACUUM_ENABLED="events,flow_runs"`: also delete old flow
    runs, with their logs and artifacts.
  - `PREFECT_SERVER_SERVICES_DB_VACUUM_RETENTION_PERIOD`: age in seconds. Default 90 days;
    must be more than 1 hour.
  - It runs with the server's background services. `prefect server start` runs them;
    with `--no-services`, run `prefect server services start` as well.
- `prefect server database reset -y` deletes **all** history. It is not a retention policy.

## Logs

- In flows and tasks: `get_run_logger()`. Its records go to the console and to the API.
  Outside a run it raises `MissingContextError`; in tests use `disable_run_logger()`.
- `@flow(log_prints=True)` sends `print` output to the run log. Child tasks inherit it.
- Level: `PREFECT_LOGGING_LEVEL`.

## Final state of a run

- The return value decides it. A raised exception means FAILED. A returned state, for
  example `Failed(message="...")`, is the final state. Any other value means COMPLETED.
- To stop as failed without a traceback, catch the expected error in the flow and
  `return Failed(message=...)`. Keep unexpected errors raising.
- Prefect 3 does not fail a flow because a task failed, unless the exception propagates
  or the flow checks the state (`task(..., return_state=True)`).
- For a CLI exit code: `state = my_flow(..., return_state=True)`, then
  `sys.exit(1 if state.is_failed() else 0)`.

## Reports: artifacts

- `prefect.artifacts.create_markdown_artifact(markdown, key=None, description=None)` and
  `create_table_artifact(table, key=None, description=None)`. `table` may be a list of
  dicts, a list of lists, or a dict of lists.
- Without a `key`, the artifact only shows in that run's Artifacts tab. With a `key`
  (lowercase letters, digits, dashes), the Artifacts page keeps its versions over runs.
- Artifacts live in the Prefect database, so the vacuum section applies to them. A file
  the project must keep for good is still written to disk; the artifact shows it next to the run.

## Caching

- The default cache policy hashes the task's inputs. An input that cannot be hashed, such
  as a database connection, needs `@task(cache_policy=NO_CACHE)` (`from prefect.cache_policies import NO_CACHE`).
  `NO_CACHE` also turns off result persistence for that task.

## Offline machine: telemetry

Two separate senders, two settings:

| Sender | Setting |
|---|---|
| server heartbeat (temporary or `prefect server start`) | `PREFECT_SERVER_ANALYTICS_ENABLED=false` |
| SDK usage telemetry in the client process | `DO_NOT_TRACK=1` |

Set them in the environment of the process that runs the server and of the one that runs
the flow, or with `prefect config set`. If code sets them with `os.environ`, it must do so
before `import prefect`.

## Windows: ConnectionResetError at exit

A red `ConnectionResetError` traceback from asyncio when a run ends on Windows: the
Prefect docs read on 2026-12-27 have no fix for it. Do not add an event-loop-policy
change or a logging filter as if it were the documented answer. First check whether it
still appears when the run uses a dedicated server (`PREFECT_API_URL`), so that no
temporary server is stopped at exit. If you then add your own workaround, label it in
the code as your own, with the reason.

## Red flags

- Output that looks like an error after a green test run or a finished flow: a
  documented mechanism was skipped. Find it; do not explain the message away.
- A flow or task that reads an environment variable, a path or a command-line value it
  could have been handed by `main()` after a check there.
- A setting name written from memory and not checked against `prefect config view` or the docs.
- Your own code for something in the Touchpoints table: a logging filter, a timing CSV,
  a report file only, a cleanup script for `prefect.db`.

## Sources

Prefect docs for 3.9.5 (via Context7, read 2026-12-27). Checked on installed 3.9.8: setting defaults,
CLI flags (`database reset -y`, `config view --show-defaults`, `server services start`), `FailedRun`.
- `v3/how-to-guides/workflows/test-workflows`: test harness, `.fn()`, `disable_run_logger`
- `v3/get-started/quickstart`, `v3/how-to-guides/self-hosted/server-cli`: temporary server, `PREFECT_API_URL`, SQLite location
- `v3/advanced/database-maintenance`, `v3/api-ref/settings-ref`: vacuum service, `PREFECT_HOME`, database URL
- `v3/how-to-guides/workflows/add-logging`: `get_run_logger`, `log_prints`
- `v3/concepts/states`, `v3/concepts/flows`, `v3/how-to-guides/migrate/upgrade-to-prefect-3`: final state
- `v3/how-to-guides/workflows/artifacts`, `v3/api-ref/python/prefect-artifacts`: artifacts
- `v3/concepts/caching`: cache policies
- `v3/concepts/telemetry`, `v3/advanced/configure-network-access`: telemetry
