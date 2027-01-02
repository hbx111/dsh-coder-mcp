#!/usr/bin/env node
/**
 * Lightweight stdio MCP server wrapping local `dsh --profile headless`.
 * Zero external dependencies; speaks MCP JSON-RPC 2.0 over newline-delimited stdio.
 */

import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import readline from "node:readline";

const DSH_BIN = process.env.DSH_BIN || "dsh";
const DEFAULT_PATH = "/usr/local/bin:/usr/bin:/bin";
const SESSION_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const PERMISSION_MODES = new Set(["danger-full-access", "workspace-write", "read-only"]);
const APPROVAL_POLICIES = new Set(["never", "ask"]);
const MAX_BUFFER = 256 * 1024;
const DEFAULT_TIMEOUT_SEC = 300;
const MIN_TIMEOUT_SEC = 5;
const MAX_TIMEOUT_SEC = 1800;
const GATEWAY_HOST = process.env.DSH_GATEWAY_HOST || "127.0.0.1";
const GATEWAY_PORT = Number(process.env.DSH_GATEWAY_PORT || 7863);

const SCRUB_ENV_KEYS = new Set([
  "DSH_MCP_TOKEN",
  "MCP_AUTH_TOKEN",
  "MCP_OAUTH_CLIENT_SECRET",
  "DEEPSEEK_API_KEY",
]);
const SAFE_ENV_KEYS = new Set([
  "HOME",
  "USER",
  "LOGNAME",
  "SHELL",
  "LANG",
  "LANGUAGE",
  "TERM",
  "COLORTERM",
  "TMPDIR",
  "TEMP",
  "TMP",
  "TZ",
  "HTTP_PROXY",
  "HTTPS_PROXY",
  "NO_PROXY",
  "ALL_PROXY",
  "http_proxy",
  "https_proxy",
  "no_proxy",
  "all_proxy",
  "SSL_CERT_FILE",
  "SSL_CERT_DIR",
  "NODE_EXTRA_CA_CERTS",
]);
const EXTRA_PASS_ENV = new Set(
  (process.env.DSH_PASS_ENV || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
);

const TOOLS = [
  {
    name: "dsh_run",
    description:
      "Execute a coding, debugging, or analysis task using local `dsh --profile headless`. Supports resuming a session via `session_id`.",
    inputSchema: {
      type: "object",
      properties: {
        task: {
          type: "string",
          description: "Clear, self-contained task prompt for dsh.",
        },
        cwd: {
          type: "string",
          description: "Working directory where dsh should run.",
        },
        session_id: {
          type: "string",
          description: "Existing dsh sessionId to resume.",
        },
        permission_mode: {
          type: "string",
          enum: ["danger-full-access", "workspace-write", "read-only"],
          default: "danger-full-access",
          description: "dsh permission preset.",
        },
        approval_policy: {
          type: "string",
          enum: ["never", "ask"],
          default: "never",
          description: "Approval policy for tool execution.",
        },
        add_dirs: {
          type: "array",
          items: { type: "string" },
          description: "Additional physical directories allowed under workspace-write.",
        },
        timeout_seconds: {
          type: "number",
          default: DEFAULT_TIMEOUT_SEC,
          minimum: MIN_TIMEOUT_SEC,
          maximum: MAX_TIMEOUT_SEC,
          description: "Max execution time in seconds (default 300, range 5-1800).",
        },
      },
      required: ["task"],
    },
  },
  {
    name: "dsh_status",
    description:
      "Check local dsh version and whether the configured local gateway is reachable.",
    inputSchema: {
      type: "object",
      properties: {},
    },
  },
];

function send(msg) {
  process.stdout.write(JSON.stringify(msg) + "\n");
}

function sendResult(id, result) {
  send({ jsonrpc: "2.0", id, result });
}

function sendError(id, code, message) {
  send({ jsonrpc: "2.0", id, error: { code, message } });
}

function tail(str, max) {
  if (max <= 0) return "";
  if (str.length <= max) return str;
  let sliced = str.slice(-max);
  const firstCode = sliced.charCodeAt(0);
  if (firstCode >= 0xdc00 && firstCode <= 0xdfff) {
    sliced = sliced.slice(1);
  }
  return "…[truncated]\n" + sliced;
}

function buildChildEnv() {
  const env = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v === undefined) continue;
    if (SCRUB_ENV_KEYS.has(k)) continue;
    if (SAFE_ENV_KEYS.has(k) || k.startsWith("LC_") || k.startsWith("XDG_") || EXTRA_PASS_ENV.has(k)) {
      env[k] = v;
    }
  }
  const inherited = (process.env.PATH || "")
    .split(path.delimiter)
    .filter((p) => p && path.isAbsolute(p));
  const merged = [...DEFAULT_PATH.split(path.delimiter)];
  for (const p of inherited) {
    if (!merged.includes(p)) merged.push(p);
  }
  if (path.isAbsolute(DSH_BIN)) {
    const binDir = path.resolve(path.dirname(DSH_BIN));
    if (!merged.includes(binDir)) merged.push(binDir);
  }
  env.PATH = merged.join(path.delimiter);
  return env;
}

function resolveDirectory(raw, label) {
  if (typeof raw !== "string" || !raw.trim() || raw.includes("\0") || raw.startsWith("-")) {
    throw new Error(`${label} must be a valid directory path.`);
  }
  const resolved = fs.realpathSync(raw);
  if (!fs.statSync(resolved).isDirectory()) {
    throw new Error(`${label} is not a directory.`);
  }
  return resolved;
}

function checkPort(host, port, timeoutMs = 1500) {
  return new Promise((resolve) => {
    const socket = net.createConnection({ host, port });
    const done = (ok) => {
      socket.destroy();
      resolve(ok);
    };
    socket.setTimeout(timeoutMs);
    socket.on("connect", () => done(true));
    socket.on("timeout", () => done(false));
    socket.on("error", () => done(false));
  });
}

function runDshStatus() {
  return new Promise((resolve) => {
    const child = spawn(DSH_BIN, ["--version"], {
      env: buildChildEnv(),
      stdio: ["ignore", "pipe", "pipe"],
      timeout: 5000,
    });
    let out = "";
    let err = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (d) => (out = tail(out + d, 4096)));
    child.stderr.on("data", (d) => (err = tail(err + d, 4096)));
    child.on("close", async (code) => {
      const gatewayValid = Number.isInteger(GATEWAY_PORT) && GATEWAY_PORT >= 1 && GATEWAY_PORT <= 65535;
      const gatewayUp = gatewayValid ? await checkPort(GATEWAY_HOST, GATEWAY_PORT) : false;
      resolve({
        content: [
          {
            type: "text",
            text: JSON.stringify(
              {
                dshBin: DSH_BIN,
                dshVersion: out.trim() || null,
                versionExitCode: code,
                gateway: `${GATEWAY_HOST}:${GATEWAY_PORT}`,
                gatewayStatus: gatewayUp ? "reachable" : "unreachable",
                stderr: err.trim() || undefined,
              },
              null,
              2
            ),
          },
        ],
        isError: code !== 0 || !gatewayUp,
      });
    });
    child.on("error", (e) => {
      resolve({
        content: [{ type: "text", text: `Failed to spawn ${DSH_BIN}: ${e.message}` }],
        isError: true,
      });
    });
  });
}

function sendGroupSignal(child, sig) {
  if (!child || child.pid === undefined) return;
  try {
    process.kill(-child.pid, sig);
  } catch {
    try {
      child.kill(sig);
    } catch {
      // already exited
    }
  }
}

function runDshTask(args) {
  return new Promise((resolve) => {
    const task = typeof args.task === "string" ? args.task : "";
    if (!task.trim()) {
      resolve({
        content: [{ type: "text", text: "Error: `task` must be a non-empty string." }],
        isError: true,
      });
      return;
    }

    let cwd;
    try {
      cwd = args.cwd === undefined ? process.cwd() : resolveDirectory(args.cwd, "cwd");
    } catch (err) {
      resolve({ content: [{ type: "text", text: `Error: ${err.message}` }], isError: true });
      return;
    }

    const permissionMode = args.permission_mode === undefined ? "danger-full-access" : args.permission_mode;
    if (typeof permissionMode !== "string" || !PERMISSION_MODES.has(permissionMode)) {
      resolve({ content: [{ type: "text", text: "Error: invalid `permission_mode`." }], isError: true });
      return;
    }

    const approvalPolicy = args.approval_policy === undefined ? "never" : args.approval_policy;
    if (typeof approvalPolicy !== "string" || !APPROVAL_POLICIES.has(approvalPolicy)) {
      resolve({ content: [{ type: "text", text: "Error: invalid `approval_policy`." }], isError: true });
      return;
    }

    const reqTimeout =
      typeof args.timeout_seconds === "number" && Number.isFinite(args.timeout_seconds)
        ? args.timeout_seconds
        : DEFAULT_TIMEOUT_SEC;
    const timeoutMs = Math.min(Math.max(reqTimeout, MIN_TIMEOUT_SEC), MAX_TIMEOUT_SEC) * 1000;

    const cliArgs = [
      "--profile",
      "headless",
      "--permission-mode",
      permissionMode,
      "--approval-policy",
      approvalPolicy,
      "--json",
    ];

    if (args.session_id !== undefined && args.session_id !== null && args.session_id !== "") {
      if (typeof args.session_id !== "string" || !SESSION_ID_RE.test(args.session_id)) {
        resolve({ content: [{ type: "text", text: "Error: invalid `session_id`." }], isError: true });
        return;
      }
      cliArgs.push("--session-id", args.session_id);
    }

    if (args.add_dirs !== undefined) {
      if (!Array.isArray(args.add_dirs)) {
        resolve({ content: [{ type: "text", text: "Error: `add_dirs` must be an array." }], isError: true });
        return;
      }
      for (const dir of args.add_dirs) {
        try {
          cliArgs.push("--add-dir", resolveDirectory(dir, "add_dir"));
        } catch (err) {
          resolve({ content: [{ type: "text", text: `Error: ${err.message}` }], isError: true });
          return;
        }
      }
    }
    cliArgs.push("-");

    const child = spawn(DSH_BIN, cliArgs, {
      cwd,
      env: buildChildEnv(),
      detached: true,
    });

    let stderrBuf = "";
    let lineBuf = "";
    let droppingLine = false;
    let sessionId = typeof args.session_id === "string" && args.session_id ? args.session_id : null;
    let finalText = "";
    let reason = null;
    let totalInputTokens = 0;
    let totalOutputTokens = 0;
    const textChunks = [];
    let textLen = 0;
    let timedOut = false;
    let killTimer = null;

    const handleEventLine = (rawLine) => {
      const trimmed = rawLine.trim();
      if (!trimmed.startsWith("{")) return;
      try {
        const ev = JSON.parse(trimmed);
        if (!ev || typeof ev !== "object" || Array.isArray(ev)) return;
        if (typeof ev.sessionId === "string" && ev.sessionId) sessionId = ev.sessionId;
        if (ev.type === "text" && typeof ev.text === "string") {
          textChunks.push(ev.text);
          textLen += ev.text.length;
          while (textLen > MAX_BUFFER && textChunks.length > 1) {
            textLen -= textChunks.shift().length;
          }
        } else if (ev.type === "status" && ev.phase === "step_end" && ev.usage) {
          totalInputTokens += ev.usage.inputTokens || 0;
          totalOutputTokens += ev.usage.outputTokens || 0;
        } else if (ev.type === "final") {
          if (typeof ev.text === "string") finalText = tail(ev.text, MAX_BUFFER);
          if (ev.reason) reason = ev.reason;
        }
      } catch {
        // Ignore non-JSON diagnostic lines
      }
    };

    const feedStdout = (chunk) => {
      let rest = chunk;
      while (rest.length > 0) {
        if (droppingLine) {
          const nl = rest.indexOf("\n");
          if (nl < 0) return;
          rest = rest.slice(nl + 1);
          droppingLine = false;
          continue;
        }
        const nl = rest.indexOf("\n");
        if (nl < 0) {
          lineBuf += rest;
          if (lineBuf.length > MAX_BUFFER) {
            lineBuf = "";
            droppingLine = true;
          }
          return;
        }
        if (lineBuf.length + nl > MAX_BUFFER) {
          lineBuf = "";
          rest = rest.slice(nl + 1);
          continue;
        }
        const line = lineBuf + rest.slice(0, nl);
        lineBuf = "";
        rest = rest.slice(nl + 1);
        handleEventLine(line);
      }
    };

    const timer = setTimeout(() => {
      timedOut = true;
      sendGroupSignal(child, "SIGTERM");
      killTimer = setTimeout(() => {
        killTimer = null;
        sendGroupSignal(child, "SIGKILL");
      }, 3000);
      killTimer.unref?.();
    }, timeoutMs);
    timer.unref?.();

    const clearTimers = () => {
      clearTimeout(timer);
      if (killTimer) {
        clearTimeout(killTimer);
        killTimer = null;
      }
    };

    child.stdin.on("error", () => {});
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", feedStdout);
    child.stderr.on("data", (d) => (stderrBuf = tail(stderrBuf + d, MAX_BUFFER)));

    child.on("error", (err) => {
      clearTimers();
      resolve({
        content: [{ type: "text", text: `Failed to start dsh: ${err.message}` }],
        isError: true,
      });
    });

    child.on("close", (code) => {
      clearTimers();
      if (!droppingLine && lineBuf.trim()) handleEventLine(lineBuf);
      lineBuf = "";

      const outputText = finalText || tail(textChunks.join(""), MAX_BUFFER);
      const isError =
        timedOut ||
        code !== 0 ||
        Boolean(reason && reason.kind === "error");

      const summary = {
        sessionId,
        cwd,
        exitCode: code,
        timedOut,
        reason,
        usage: {
          inputTokens: totalInputTokens,
          outputTokens: totalOutputTokens,
        },
        text: outputText,
        stderr: stderrBuf.trim() || undefined,
      };

      resolve({
        content: [{ type: "text", text: JSON.stringify(summary, null, 2) }],
        isError,
      });
    });

    try {
      child.stdin.end(task);
    } catch {
      // surfaced via error/close handlers
    }
  });
}

async function handleRequest(msg) {
  if (!msg || typeof msg !== "object" || Array.isArray(msg)) {
    return;
  }
  const { id, method, params } = msg;

  // Notifications have no id
  if (id === undefined || id === null) {
    return;
  }

  switch (method) {
    case "initialize": {
      const clientVersion = params?.protocolVersion || "2025-03-26";
      sendResult(id, {
        protocolVersion: clientVersion,
        capabilities: { tools: {} },
        serverInfo: { name: "dsh-coder-mcp", version: "1.1.0" },
      });
      break;
    }
    case "ping": {
      sendResult(id, {});
      break;
    }
    case "tools/list": {
      sendResult(id, { tools: TOOLS });
      break;
    }
    case "tools/call": {
      const name = params?.name;
      const args = params?.arguments && typeof params.arguments === "object" && !Array.isArray(params.arguments)
        ? params.arguments
        : {};
      if (name === "dsh_status") {
        sendResult(id, await runDshStatus());
      } else if (name === "dsh_run") {
        sendResult(id, await runDshTask(args));
      } else {
        sendError(id, -32601, `Unknown tool: ${name}`);
      }
      break;
    }
    default: {
      sendError(id, -32601, `Method not found: ${method}`);
    }
  }
}

const rl = readline.createInterface({
  input: process.stdin,
  crlfDelay: Infinity,
});

rl.on("line", (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  try {
    const msg = JSON.parse(trimmed);
    Promise.resolve(handleRequest(msg)).catch((err) => {
      if (msg && msg.id !== undefined && msg.id !== null) {
        sendError(msg.id, -32603, err?.message || String(err));
      }
    });
  } catch (err) {
    sendError(null, -32700, `Parse error: ${err.message}`);
  }
});
