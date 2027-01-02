# dsh-coder-mcp

Lightweight MCP (Model Context Protocol) wrappers around local `dsh --profile headless`, with zero external dependencies (Node.js built-ins only; Node `^22.19.0` or `>=24.0.0`).

## Files

- `server.mjs` — **stdio** MCP server (`v1.1.0`, newline-delimited JSON-RPC 2.0). Exposes `dsh_run` and `dsh_status`.
- `http-server.mjs` — **Streamable HTTP** MCP server (**`v2.0.0`**, evolved from `dsh-la-mcp v1.2.0`). Exposes `dsh_status`, `dsh_run`, `dsh_start`, `dsh_poll`, and `dsh_cancel`.
- `.env.example` — Example environment variables for `http-server.mjs`.

## Highlights (`http-server.mjs` v2.0.0)

- **Auth endpoints**: `POST /mcp` (`Authorization: Bearer <token>`) and `POST /t/<token>/mcp` (path token for clients without custom headers), plus unauthenticated `GET`/`HEAD /healthz`. Uses SHA-256 + `crypto.timingSafeEqual` (no length timing oracle). If an `Authorization` header is present and invalid, it returns `401` without falling back to the path token.
- **Protocol negotiation**: `2025-11-25`, `2025-06-18`, `2025-03-26`, with MCP tool `annotations` (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`) and strict runtime argument validation.
- **Atomic job persistence**: Snapshots written atomically (`O_EXCL` + `O_NOFOLLOW` + rename) to `DSH_JOBS_DIR/<job_id>.json` (`0700`/`0600`, retains latest 50 finished jobs, validates `job_id` format). On restart, stale `running` jobs are restored as `interrupted` and stray `*.tmp` files are cleaned up.
- **Process-group lifecycle & watchdog**: Runs `dsh` in a detached process group (`SIGTERM` → `5s` → `SIGKILL`; shorter during graceful shutdown) with a configurable max runtime (`DSH_JOB_MAX_SEC`, default `1800s`).
- **Allowlisted environment & safe prompt delivery**: Passes only allowlisted env vars (plus optional `DSH_PASS_ENV`, always stripping secret keys), and passes prompts via `stdin` (`-`) to avoid `ARG_MAX` limits and leading-dash parsing issues.
- **Token-saving `dsh_poll`**: Returns `elapsed_sec`, `tool_calls_count`, and only the last 5 tool calls by default (`recent_tools` / `include_tools: true` to fetch up to 200 recorded steps). Reply and stderr cap is 128K UTF-16 code units.
- **Non-blocking `dsh_run` timeout**: Waits `35s` by default (`timeout_sec`, range `5–600s`); on timeout the job keeps running in background and can be fetched via `dsh_poll`.

## Breaking Changes from `e42c06f` (OAuth 2.1 / Legacy SSE)

The previous `http-server.mjs` (tagged `1.2.0` at commit `e42c06f`) has been replaced in-place with the Streamable HTTP implementation (`2.0.0`):

- **Removed transports & auth**: OAuth 2.1 (`/.well-known/*`, `/oauth/authorize`, `/oauth/token`, `/oauth/register`), legacy HTTP+SSE (`/sse`, `/messages`), `X-API-Key`, `?token=` query auth, and `/` MCP alias.
- **Default port & health endpoint**: Port changed `3085` → `7864` (`PORT` / `MCP_PORT`); `/health` JSON replaced by `GET`/`HEAD /healthz` plain text `ok`; `DELETE` now returns `200 {"ok":true}` (was `204`); `GET /mcp` returns `405 Method Not Allowed`.
- **Tool schema & behavior**:
  - `dsh_run` / `dsh_start` renamed required parameter `task` → `prompt` (note: stdio `server.mjs` still uses `task`).
  - Removed args `permission_mode`, `approval_policy`, `add_dirs`, `timeout_seconds` (now `timeout_sec` on `dsh_run` only), and `tail_chars` (replaced by `include_tools` / `recent_tools`).
  - Response fields changed from camelCase to snake_case (`job_id`, `session_id`, `elapsed_sec`, `reply`, `tool_calls`, etc.) and statuses changed (`completed`/`failed` → `done`/`error`, plus `interrupted`).
  - `dsh_run` timeout no longer kills the child process (default `35s` vs `300s`); it continues running in the background.
  - `dsh_status` no longer probes a local `wb2api` gateway.

To retrieve the archived **OAuth 2.1 + Legacy SSE** version:

```bash
git show e42c06f:http-server.mjs > http-server-oauth.mjs
git show e42c06f:.env.example > .env.oauth.example
```

## Usage

### Stdio mode (`server.mjs`)

```json
{
  "mcpServers": {
    "dsh-coder": {
      "command": "node",
      "args": ["/path/to/dsh-coder-mcp/server.mjs"],
      "env": {
        "DSH_BIN": "dsh"
      }
    }
  }
}
```

### Streamable HTTP mode (`http-server.mjs` v2.0.0)

Copy `.env.example` to `.env`, set `DSH_MCP_TOKEN` (and `DSH_BIN` to an absolute path under systemd user services), then run:

```bash
set -a && source .env && set +a
node http-server.mjs
```

Environment variables:
- `HOST` / `PORT` / `DSH_MCP_TOKEN` — bind address, port (`7864`), and secret token (fallback: `MCP_HOST`, `MCP_PORT`, `MCP_AUTH_TOKEN`).
- `DSH_BIN` — path to `dsh` binary (default `dsh`; use absolute path in systemd services with minimal `PATH`).
- `MCP_SERVER_NAME` — `serverInfo.name` override (default `dsh-coder-mcp`).
- `DSH_DEFAULT_CWD` — default task working directory (default `os.homedir()`).
- `DSH_ALLOWED_CWDS` — optional comma-separated allowlist of allowed `cwd` roots.
- `DSH_PASS_ENV` — optional comma-separated extra env var names to pass to child processes.
- `DSH_CORS_ORIGIN` — optional exact CORS origin allowlist (default: disabled).
- `DSH_RESUME_FLAG` — session resume flag (default `--session-id`).
- `DSH_EXTRA_ARGS` — extra flags appended to `dsh --profile headless --json` (default empty in code; quote-aware parsing).
- `DSH_MCP_MAX_JOBS` — max concurrent running jobs (default `4`, range `1–64`).
- `DSH_JOB_MAX_SEC` — max runtime per job in seconds (default `1800`, range `1–86400`).
- `DSH_JOBS_DIR` — persistent job snapshot directory (default `~/.dsh-coder-mcp/jobs`).

Endpoints:
- `GET` / `HEAD /healthz` — returns `ok` (no auth; other methods return `405`).
- `POST /mcp`, `POST /t/<token>/mcp` — Streamable HTTP JSON-RPC 2.0 (batch size ≤ 20).
- `DELETE /mcp`, `DELETE /t/<token>/mcp` — returns `200 {"ok":true}`.
- `OPTIONS /mcp`, `OPTIONS /t/<token>/mcp` — returns `204` (CORS headers emitted only when `DSH_CORS_ORIGIN` matches).
- `GET /mcp`, `GET /t/<token>/mcp` — returns `405 Method Not Allowed` (`Allow: POST, DELETE, OPTIONS`, after auth).

Quick check:

```bash
curl -sS -X POST http://127.0.0.1:7864/mcp \
  -H "Authorization: Bearer $DSH_MCP_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

## Tools (`http-server.mjs`)

| Tool | Purpose | Key Args (`*` = required) |
|---|---|---|
| `dsh_status` | Node/`dsh` version, limits, persistence status, active job IDs | — |
| `dsh_run` | Run and wait (default `35s`, `5–600s`; continues in background on timeout) | `prompt`*, `cwd`, `session_id`, `timeout_sec`, `include_tools`, `recent_tools` |
| `dsh_start` | Start a background task immediately and return `job_id` | `prompt`*, `cwd`, `session_id` |
| `dsh_poll` | Inspect status, reply, elapsed time, and recent tool calls | `job_id`*, `include_tools`, `recent_tools` |
| `dsh_cancel` | Terminate a running task's process group (`SIGTERM` → `SIGKILL`) | `job_id`* |

## Security Notes

- Keep `http-server.mjs` bound to `127.0.0.1` behind a TLS reverse proxy (e.g. Caddy, Cloudflare Tunnel) and store `.env` with mode `0600`.
- `DSH_EXTRA_ARGS="--permission-mode danger-full-access --approval-policy never"` grants unattended agent execution with the service user's permissions — only share the endpoint/token with trusted clients, optionally constrain `DSH_ALLOWED_CWDS`, and rotate tokens regularly.
- Avoid enabling access logs that record full `/t/<token>/mcp` paths.
