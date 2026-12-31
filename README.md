# dsh-coder-mcp

Lightweight MCP (Model Context Protocol) wrappers around local `dsh --profile headless`, with zero external dependencies.

## Files

- `server.mjs` — stdio MCP server (newline-delimited JSON-RPC 2.0). Exposes `dsh_run` and `dsh_status`.
- `http-server.mjs` — Remote HTTP/SSE MCP server with OAuth 2.1 (RFC 9728 / RFC 8414 / PKCE / DCR / refresh tokens). Supports MCP Streamable HTTP (`/mcp`), legacy HTTP+SSE (`/sse` + `/messages`), and exposes `dsh_run`, `dsh_status`, `dsh_start`, `dsh_poll`, `dsh_cancel`.
- `.env.example` — Example environment variables for `http-server.mjs`.

## Usage

### Stdio mode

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

### HTTP/SSE + OAuth 2.1 mode

Copy `.env.example` to `.env`, fill in `MCP_AUTH_TOKEN`, `MCP_OAUTH_CLIENT_SECRET` and `MCP_PUBLIC_URL`, then run:

```bash
set -a && source .env && set +a
node http-server.mjs
```

Endpoints:
- `GET /health`
- `POST/GET/DELETE /mcp` (Streamable HTTP)
- `GET /sse`, `POST /messages` (Legacy HTTP+SSE)
- `/.well-known/oauth-protected-resource`, `/.well-known/oauth-authorization-server`
- `GET/POST /oauth/authorize`, `POST /oauth/token`, `POST /oauth/register`
