# Mirror Agent

Run the full reference agent from the repository root after trying a [single memory behavior](../README.md).

```sh
PYTHONPATH=src python3 usage_examples/mirror_agent/mirror_agent_demo.py --format text
```

The script uses a temporary store. Check for `passed` beside each scenario
and `ok` for both journal and replay. The capacity scenario deliberately
triggers red pressure. Use `--format json` to inspect the frame, loaded page,
governance decisions and evidence behind the responses.

For the browser inspector and chat, start the UI and open the printed
loopback address. This command uses a fresh database and the local renderer.

```sh
PYTHONPATH=src python3 usage_examples/mirror_agent/mirror_agent_ui.py \
  --host 127.0.0.1 --port 0 --lm offline --db "$(mktemp -d)/mirror.sqlite3"
```

Port `0` lets the OS choose a free port. Stop the UI with Ctrl+C. The
database remains in the temporary directory. The default `--lm codex`
mode sends chat prompts with selected memory context to a configured Codex
CLI. Keep `--lm offline` for a self-contained trial.
[Demo specification](../../docs/mirror-agent-demo-spec.md)
