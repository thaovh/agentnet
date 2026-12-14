# Probes against the real `claude` CLI (2.1.346)

Run by hand against a live relay and agentd; they confirm what the plan assumed.

| Question | Result |
|---|---|
| Does `--resume <id>` keep the same `session_id`? | Yes. |
| Does `--allowedTools mcp__agentnet` approve every bridge tool under `dontAsk`? | Yes. A real Claude answered an ask in about 4 s through `channel_answer`. |
| Does `dontAsk` + `allowedTools` block other tools? | Yes. `git push` and `touch` were denied and listed in `permission_denials`. |
| Do two concurrent `--resume` runs of one session both run? | Yes, so agentd needs the per-session lock it has. |
| Is a blocking MCP tool call cut off early? | Not at 100 s. A `channel_ask` to an offline machine was held for 11 m 7 s (about the 660 s ask timeout) and the CLI exited 0 (cost 0.142 USD). |

Not probed: Windows, and a tool wait longer than the ask timeout.
