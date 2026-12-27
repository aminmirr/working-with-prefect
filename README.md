# working-with-prefect

An agent skill for writing, testing, running and debugging Python code that uses [Prefect](https://www.prefect.io) 3. It points the agent to Prefect's documented mechanisms, so it does not write its own glue code.

It follows the [Agent Skills](https://agentskills.io) format: one `SKILL.md`, no scripts and no dependencies.

## What it covers

- Command-line entry points that check input before the flow starts
- Testing flows with `prefect_test_harness`
- Temporary and dedicated servers, and the dashboard
- `EventsWorker` warnings and lost run history
- Database location, full disks and removing old runs
- Logs, final run state, artifacts and caching
- Telemetry on offline machines
- `ConnectionResetError` at exit on Windows

## Install

With the [skills CLI](https://skills.sh/docs/cli):

```bash
npx skills add aminmirr/working-with-prefect
```

Or, for Claude Code, clone it into your personal skills folder:

```bash
git clone https://github.com/aminmirr/working-with-prefect.git ~/.claude/skills/working-with-prefect
```

To use it in one project only, clone it into that project's `.claude/skills/` folder.
For other agents that support Agent Skills, put the folder where that agent looks for skills.

## Use

The agent loads the skill when you work on code that imports `prefect`, or hit one of the messages it covers. You can also call it directly in Claude Code:

```
/working-with-prefect
```

Written from the Prefect 3.9.5 docs, with some behavior checked on 3.9.8. See "Sources" in [SKILL.md](SKILL.md). This is an unofficial project, not affiliated with Prefect.

## License

[MIT](LICENSE)
