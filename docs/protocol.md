# agentnet protocol (v1)

Source of truth for relay, agentd, bridge and relayctl. The Go types live in
`internal/protocol`; when this file and the code disagree, fix one of them.

## 1. Concepts

- **Channel**: one project. Every table and message carries it. MVP: one channel per machine.
- **Role**: `[a-z0-9][a-z0-9_-]{0,31}`; `relay` is reserved. A role has at most one active machine.
- **Session name**: a mailbox on a machine. Address `backend` = session `inbox`; `backend/orders` = session `orders`; `*` = every machine except the sender.
- **Machine**: one agentd with one token bound to one role in one channel.
- **Session ID** (Claude Code's): local to the machine. It is reported to the relay for the dashboard only and is **never** forwarded: it is not a field of `Envelope`, `peers_result` lists names only, and the history API omits it.

## 2. Envelope

```json
{"id":"01M9...","channel":"shop-project","from":"backend","to":["app"],"type":"notify",
 "reply_to":null,"task":"T1","hops":0,"body":"API /orders deployed","ref":{"commit":"a1b2c3","openapi":"docs/api.yaml"},"sent":1797265781}
```

| Field | Rule |
| --- | --- |
| `id` | ULID assigned by the relay; id order is time order |
| `from` | Assigned by the relay from the sender's token. Never trusted from the client. `relay` for system messages |
| `to` | Addresses (see §1). Empty only for history entries of type `task_update` |
| `type` | `notify`, `ask`, `answer`, `task_update` (history only), `task_ready` (relay only). Machines may send only the first three |
| `reply_to` | Required for `answer`; must reference an `ask` addressed to the answering role |
| `hops` | See §6 |
| `body` | 1 to 16384 bytes |
| `ref` | `{commit, openapi, url}`; the real content lives in the repo |
| `sent` | Unix seconds, set by the relay |

## 3. Connection and handshake

1. `agentd` opens `wss://<relay>/ws` with `Authorization: Bearer <machine token>` and subprotocol `agentnet.v1`.
2. No/other subprotocol: close **4426**. Unknown or revoked token: close **4401**.
3. Relay sends `hello` `{machine_id, role, channel, heartbeat_sec}`.
4. `agentd` sends `register` `{sessions:[{name, session_id, status}]}` (10 s deadline).
5. Relay sends `ready` `{pending_count}` followed by every open delivery of that machine in `message_id` order, then starts live delivery. Both happen under one lock, so a live message can never overtake the backlog.
6. A second connection with the same token replaces the first, which is closed with **4409**.
7. Ping every 20 s; 60 s without a reply = offline.

| Close | Meaning | agentd |
| --- | --- | --- |
| 4401 | bad/revoked token | stop, tell the user to join again |
| 4409 | replaced by another connection | stop, do not reconnect |
| 4426 | protocol not supported | stop, tell the user to update |
| other | network | reconnect: 1 s doubling to 60 s, with jitter |

## 4. Frames

Every frame is a JSON object with `type`. Requests carry `req_id`; the answer (or an `error`) echoes it.

| Direction | type | Fields |
| --- | --- | --- |
| relay→m | `hello` | `machine_id, role, channel, heartbeat_sec` |
| m→relay | `register` | `sessions` |
| relay→m | `ready` | `pending_count` |
| m→relay | `send` | `req_id, client_msg_id, to, msg_type, body, ref, reply_to, task, timeout_sec, hops` |
| relay→m | `send_ok` | `req_id, message_id` |
| relay→m | `deliver` | `envelope` |
| m→relay | `ack` | `message_id` |
| relay→m | `ask_expired` | `message_id` |
| m→relay | `session_update` | `sessions` |
| m→relay | `peers` / relay→m `peers_result` | `req_id` / `req_id, peers` |
| m→relay | `task_list` / relay→m `task_list_result` | `req_id` / `req_id, tasks` |
| m→relay | `task_update` | `req_id, id, status, note, ref` |
| relay→m | `task_changed` | `changed_task` (and `req_id` when it answers a `task_update`) |
| relay→m | `error` | `req_id, code, message` |

Deviation from the original plan: the task object in `task_changed` is carried in the field `changed_task`, because `task` already means "task id" on `send`.

`client_msg_id` makes `send` idempotent: the same value from the same machine returns the original `send_ok`, never a second message.

### Error codes

`invalid`, `unknown_role`, `hops_exceeded`, `ask_limit`, `rate_limited`, `task_not_owned`, `bad_transition`, `secret_detected`, `not_found`.

## 5. Delivery: at least once

Each (message, recipient machine) is a row in `deliveries`: `pending → sent → acked`, or `expired`.

- Relay sends `deliver`, marks `sent`.
- `agentd` writes the message to its local SQLite inbox **then** sends `ack`. Ack means "stored durably", not "handled".
- No ack within `redeliver_after_sec` (30 s): resend on the same connection.
- On reconnect: every `pending` and `sent` row, in id order.
- Duplicates are expected; agentd drops a message whose id is already in its inbox but still acks it.
- `notify`/`answer`/`task_ready` expire after `notify_ttl_days`. An `ask` expires at its timeout; if still unanswered the relay marks it expired and sends `ask_expired` to the asker.
- A revoked machine's open deliveries expire.

Local inbox states: `queued → running → handled`, or `failed` after 3 failed wake-ups. Rows left `running` by a crash go back to `queued` at startup.

## 6. Loop control

- `hops` of a message = max(`hops` the sender reports, parent `hops` + 1 for an `answer`). agentd reports *triggering message's hops + 1* for anything sent while handling a wake-up (it passes the number to the bridge for that run), and 0 otherwise. The relay rejects `hops > max_hops` (default 6) with `hops_exceeded`.
  The sender's number is not verifiable by the relay; it is a circuit breaker against loops, not an access control. The hard limits that do not depend on honesty are the rate limit, the per-task ask cap and the wake-up cap on each machine.
- `ask_limit`: at most `max_asks_per_task` (10) asks carrying the same `task`.
- `rate_limited`: at most `messages_per_minute` (30) per machine.
- agentd: `max_wakes_per_hour` (20) wake-ups; when reached, the session shows `throttled` on the dashboard and messages wait.
- `channel_ask` times out after 10 min by default (max 1 h).

## 7. Task board

Statuses: `blocked`, `ready`, `in_progress`, `waiting`, `done`, `failed`. `waiting` means the task asked the admin a question (section 7b); only the relay or the admin leaves it.

- Only the admin creates and edits tasks (HTTP API / `relayctl task` / dashboard). Machines only change the status of tasks they own.
- Create: `ready` if every dependency is `done`, else `blocked`. Unknown dependency: 400. A cycle: 409.
- Machine transitions: `ready→in_progress|done|failed`, `in_progress→done|failed`, `failed→in_progress` (retry). Anything else: `bad_transition`.
- When a task becomes `done`, every `blocked` task whose dependencies are all `done` becomes `ready` and the relay sends it a `task_ready` message from `relay` to the owner role, highest `priority` first (message ids follow that order).
- `failed` never unlocks anything: dependants stay `blocked` and the dashboard raises an alert.
- A task that became `ready` while its owner had no connection or no machine is announced when the owner's machine next connects.
- `PATCH` can change dependencies, owner, priority, status (admin override) and re-evaluates `blocked`/`ready`.

## 7b. Topics: the admin briefs, agents ask back

A topic is an admin-written brief shared with the roles it tags (`topics` table; `topic_id` on `tasks` and `messages`).

- The admin creates it (`POST /api/topics`, `relayctl topic new`, dashboard `/dashboard/topics`) with a title, a description, up to 8 roles, and optionally which role waits for which. Each tagged role gets exactly one task, id `<topic>-<role>`; a role with no wait is `ready` at once and is woken with a `task_ready` plus an `admin` message holding the brief.
- `admin` is a reserved role. A machine cannot join as it, address it, or send as it. Messages with `from: "admin"`, `type: "admin"` come only from the admin API; agentd shows them as `<admin-message>` blocks, which it treats as instructions (the allowed-tool list and `dontAsk` still apply). Everything from other machines stays `<channel-message>` data.
- Frames from a tagged machine: `topic_read` → `topic_result`, `topic_post` → `send_ok`, `topic_ask` → `send_ok`. An untagged role gets `not_found` for all three.
- `topic_ask` never blocks. It stores the question (`type: topic_ask`, `to: ["admin"]`, delivered to no machine), moves the role's task to `waiting` and the agent ends its turn. At most `max_asks_per_task` questions per task.
- The admin replies (`POST /api/topics/{id}/replies`, `{body, to?, approve?}`). With no `to` it goes to the roles that are `waiting`, else to every role with a `ready` or `in_progress` task. A waiting task returns to `in_progress` and its machine is woken. A machine cannot leave `waiting` itself.
- `approve: "deploy_production"` (exactly one role in `to`) sets `approve` on that one message. It is set only by the relay from the admin API; agentd adds the configured `production_deploy` command to the allowed tools of the run that handles that message and of no other run.
- A topic is `done` when all its tasks are `done`, or `closed` by the admin (`PATCH /api/topics/{id}`); neither takes new asks or replies.
- The dashboard marks a task `waiting` for more than 4 hours.

## 8. Local RPC (agentd ⇄ bridge, relayctl)

JSON-RPC 2.0, one JSON object per line.

| OS | Transport | Protection |
| --- | --- | --- |
| macOS, Linux | Unix socket `<home>/agentd.sock` | home `0700`, socket `0600` |
| Windows | TCP `127.0.0.1:<port>` (port in `agentd.port`) | first line of each connection is the token in `agentd.token` (`0600`) |

Methods: `channel.post`, `channel.ask`, `channel.answer`, `channel.inbox`, `channel.peers`, `task.list`, `task.update`, `agentd.status`.
Extra errors: `-32001` relay offline (a `post`/`answer` is queued in the local outbox and resent with the same `client_msg_id`; an `ask` is not queued), `-32002` hop/rate/ask limit, `-32003` no answer in time.

`channel.inbox` marks what it returns as handled.

## 9. Waking an agent

`agentd` runs, in the repo configured as `runner.workdir`, with the prompt on stdin:

```
claude -p [--resume <session_id>] --output-format json --mcp-config <home>/run/<session>.mcp.json
       --allowedTools "<allowed_tools>,mcp__agentnet" --permission-mode dontAsk
       --append-system-prompt "<fixed rules>" --max-budget-usd <n>
```

- The first wake of a session runs without `--resume`; `session_id` is read from the JSON result and stored. Later wakes resume it.
- Per-run MCP file: the bridge gets `--home`, `--session` and `--hops` (the hop count of this run). All paths are absolute because the CLI runs in a different cwd.
- At most one run per mailbox session; messages arriving meanwhile are batched (max 10, id order) into the next wake.
- Messages are framed as `<channel-message id from type task hops sent>…</channel-message>` with `&` and `<` escaped in the body; a fixed instruction follows. Bodies over 16 KB are cut and say so.
- An `answer` to a `channel_ask` that is waiting is handed straight to that tool call and does not wake anyone.
- Exit 0: messages `handled`. Non-zero: back to `queued`, up to 3 attempts, then `failed` and the session shows `error`.
- SIGINT first, SIGTERM/kill after 10 s.

### Verified against the real CLI (claude 2.1.346, 2026-12-14)

| Check | Result |
| --- | --- |
| `--resume` keeps the id | Same `session_id` every run |
| `mcp__agentnet` in `--allowedTools` | Approves every tool of that server |
| Two processes resuming one session | Both run; transcripts can interleave, so agentd keeps its own per-session lock |
| `dontAsk` + `--allowedTools` vs `git push` and `touch` | Both denied, recorded in `permission_denials` |
| Tool-call wait | see `docs/cli-probe.md` |
| Relative `--mcp-config` path | Fails with `Invalid MCP configuration` because the CLI runs in the repo; always pass absolute paths |
| Not using `--bare` | Works with the logged-in account |

## 10. HTTP API

All JSON with `Authorization: Bearer <token>`.

| Endpoint | Token | Notes |
| --- | --- | --- |
| `POST /api/join` | none (invite in body) | single-use code, 24 h; 10 tries/min per IP |
| `POST /api/invites` | admin | `{role}`; 409 if the role already has a machine |
| `GET /api/machines`, `DELETE /api/machines/{id}` | admin | delete = revoke + close connection with 4401 |
| `GET/POST /api/tasks`, `PATCH/DELETE /api/tasks/{id}` | admin | 409 on cycles or deleting a depended-on task |
| `GET/POST /api/topics`, `GET/PATCH /api/topics/{id}`, `POST /api/topics/{id}/replies` | admin | section 7b |
| `GET /api/messages?after=&limit=` | admin | history by id |
| `GET /api/audit` | admin | latest 200 |
| `POST /api/messages` | machine | `notify` only; optional `task` + `task_status` updates that task of the same machine in the same call |
| `GET /healthz` | none | 200 when SQLite answers |
| `GET /dashboard` … | admin token → cookie session | HttpOnly, SameSite=Strict, CSRF token on every POST |

Secrets are stored hashed (SHA-256); tokens and invites are shown once.
