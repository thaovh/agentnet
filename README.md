# agentnet

Several machines, each running Claude Code with its own account, join one project channel to tell each
other what is done, ask questions, and run work in dependency order. Machines exchange messages and
commit references only: never accounts, never source code.

```
relay (VPS) ──wss── agentd (every machine) ──spawns──> claude -p --resume … ──MCP stdio──> bridge
    │                    ▲ unix socket / loopback TCP                                         │
    └─ SQLite, dashboard └──────────────── relayctl (hooks, CI) ◄───────────────────────────┘
```

Design and decisions: `Plan code mạng agent Claude Code đa máy (Go).md`. Wire protocol: `docs/protocol.md`.
What was checked against the real CLI: `docs/cli-probe.md`.

## Build

```sh
make build            # bin/relay bin/agentd bin/bridge bin/relayctl  (Go 1.27, no CGO)
make test             # go vet + go test -race ./...
```

## Run it (about five minutes, on one machine to try)

```sh
# 1. relay. Production: TLS via deploy/relay.toml. For a local trial: insecure = true.
cat > relay.toml <<'T'
[server]
listen = "127.0.0.1:8443"
db_path = "relay.db"
insecure = true          # development only; the relay refuses to start without TLS otherwise
T
bin/relay admin create-channel shop-project --config relay.toml      # prints the admin token once
bin/relay serve --config relay.toml &

# 2. admin settings for relayctl
export RELAY_URL=http://127.0.0.1:8443 RELAY_ADMIN_TOKEN=at_...

# 3. add a machine (repeat per role, each with its own repo and AGENTNET_HOME / --home)
CODE=$(bin/relayctl invite --insecure --role backend | tail -1)
bin/agentd join --home ~/.agentnet-backend --relay ws://127.0.0.1:8443 --invite "$CODE" \
    --workdir ~/code/shop-backend --bridge-bin "$PWD/bin/bridge" --insecure
bin/agentd run --home ~/.agentnet-backend &

# 4. a dependency chain
bin/relayctl task add --insecure --id T1 --title "Deploy /orders"   --owner backend
bin/relayctl task add --insecure --id T2 --title "Orders screen"    --owner app --depends T1
bin/relayctl task add --insecure --id T3 --title "Web orders page"  --owner web --depends T2
```

T1's owner is woken first; when it reports `done` the relay wakes the owner of T2, and so on.
A `failed` task keeps everything after it `blocked` and raises an alert on the dashboard (`/dashboard`,
log in with the admin token).

Backend deploy hook: `hooks/post-deploy.sh` (see also `hooks/claude-code-settings.example.json` and
`hooks/github-actions.example.yml`).

## Safety model in one paragraph

Messages from other machines are data. agentd wraps them in `<channel-message>` blocks (with `<` and `&`
escaped), appends fixed rules to the system prompt, and runs the CLI with `--permission-mode dontAsk` and a
narrow `--allowedTools` list, so deploys, pushes and arbitrary shell are denied. Limits: hop count,
asks per task, messages per minute, wake-ups per hour, budget per wake-up. Tokens are per machine, stored
hashed, revocable; invites are single use. Never put a relay token in a repo.

### Git, CI/CD and deploy permissions

`agentd join` writes three tool lists (`config.toml`, `[runner]`):

| Key | Contents | When |
| --- | --- | --- |
| `allowed_tools` | read/edit/write, `npm test`, `git add`, `git commit`, the bridge | every run |
| `work_tools` | `git push origin agent/<role>/*`, `gh pr create`/`checks`, `gh run view`, `./scripts/deploy-staging.sh` | only while the role has a `ready` or `in_progress` task; left out if the relay cannot be asked |
| `denied_tools` | force push, `--no-verify`, `--amend` | every run (`--disallowedTools`) |
| `production_deploy` | `./scripts/deploy-production.sh` | only for the run that handles an admin message with `approve: deploy_production` |

These are command patterns and can be worked around, so also protect the main branch and production on the git host and give each machine its own least-privilege deploy token, passed through `runner.pass_env` (`GH_TOKEN`, `SSH_AUTH_SOCK`), never through the channel. Push, CI and staging need working git credentials on that machine.

### Topics

The admin writes a brief on the dashboard (`/dashboard/topics`) or with `relayctl topic new --title … --body … --roles backend,app,web --after app=backend,web=backend`. Each tagged role gets one task and is woken with the brief. An agent that needs a business answer calls `topic_ask_admin` and ends its turn; the admin answers on the topic page (`relayctl topic reply ID --body …`) and the agent is woken again. `docs/protocol.md` section 7b has the rules.

### Known limits (from the security audit)

- A woken session works on messages from other roles. The default tools (`Read`, `Edit`, `Write`, `Bash(npm test *)`, `git add`, `git commit`, and while a task is open `git push` to `agent/<role>/*`, `gh` and the staging deploy)
  let a model that obeys injected text change code, push a work branch and deploy staging. Trust the roles in your channel, or narrow the list.
  The CLI gets only an allow-listed environment (`runner.pass_env` adds names), so cloud credentials in the daemon's
  environment are not passed on.
- `hops` is reported by the sender; it is a loop circuit breaker, not an access control. The hard bounds are the
  per-minute rate limit, the per-task ask cap, the wake-up cap and the per-wake budget.
- Behind a reverse proxy, set `trusted_proxies = ["10.0.0.0/8"]` (addresses or CIDRs of the proxies) under `[server]`: the relay then takes the client address from `X-Forwarded-For` for rate limiting, but only for requests that arrive from those proxies. Without it every client shares the proxy's address.

## Layout

`cmd/{relay,agentd,bridge,relayctl}` · `internal/{protocol,hub,store,tasks,auth,config,runner,localrpc,agent,bridge,web}` ·
`internal/e2e` (relay + 4 agentd + fake `claude`) · `testdata/fakeclaude` · `hooks/` · `deploy/` · `docs/`.
