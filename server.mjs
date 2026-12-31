#!/usr/bin/env node
/**
 * Lightweight stdio MCP server wrapping local `dsh --profile headless`.
 * Zero external dependencies; speaks MCP JSON-RPC 2.0 over newline-delimited stdio.
 */

import { spawn } from "node:child_process";
import net from "node:net";
import readline from "node:readline";

const DSH_BIN = process.env.DSH_BIN || "dsh";
const DEFAULT_PATH = "/usr/local/bin:/usr/bin:/bin";

const TOOLS = [
  {
    name: "dsh_run",
    description:
      "Execute a coding, debugging, or analysis task using local DeepSeek Harness (`dsh --profile headless`, configured with `wb/cn-deepseek-v4.1-flash`). Supports resuming a session via `session_id`.",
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
          default: 300,
          description: "Max execution time in seconds (default 300).",
        },
      },
      required: ["task"],
    },
  },
  {
    name: "dsh_status",
    description:
      "Check local dsh version and whether the local wb2api gateway (127.0.0.1:7863) is reachable.",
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
      env: { ...process.env, PATH: `${DEFAULT_PATH}:${process.env.PATH || ""}` },
    });
    let out = "";
    let err = "";
    child.stdout.on("data", (d) => (out += d.toString()));
    child.stderr.on("data", (d) => (err += d.toString()));
    child.on("close", async (code) => {
      const wbGatewayUp = await checkPort("127.0.0.1", 7863);
      resolve({
        content: [
          {
            type: "text",
            text: JSON.stringify(
              {
                dshBin: DSH_BIN,
                dshVersion: out.trim() || null,
                versionExitCode: code,
                wbGateway127_0_0_1_7863: wbGatewayUp ? "reachable" : "unreachable",
                stderr: err.trim() || undefined,
              },
              null,
              2
            ),
          },
        ],
        isError: code !== 0 || !wbGatewayUp,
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

    const cwd = args.cwd || process.cwd();
    const permissionMode = args.permission_mode || "danger-full-access";
    const approvalPolicy = args.approval_policy || "never";
    const timeoutMs = Math.max(5, Number(args.timeout_seconds || 300)) * 1000;

    const cliArgs = [
      "--profile",
      "headless",
      "--permission-mode",
      permissionMode,
      "--approval-policy",
      approvalPolicy,
      "--json",
    ];

    if (args.session_id) {
      cliArgs.push("--session-id", String(args.session_id));
    }
    if (Array.isArray(args.add_dirs)) {
      for (const dir of args.add_dirs) {
        if (typeof dir === "string" && dir.trim()) {
          cliArgs.push("--add-dir", dir.trim());
        }
      }
    }
    cliArgs.push("-");

    const child = spawn(DSH_BIN, cliArgs, {
      cwd,
      env: { ...process.env, PATH: `${DEFAULT_PATH}:${process.env.PATH || ""}` },
    });

    let stdoutBuf = "";
    let stderrBuf = "";
    let timedOut = false;

    const timer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGTERM");
      setTimeout(() => child.kill("SIGKILL"), 3000);
    }, timeoutMs);

    child.stdout.on("data", (d) => (stdoutBuf += d.toString()));
    child.stderr.on("data", (d) => (stderrBuf += d.toString()));

    child.on("error", (err) => {
      clearTimeout(timer);
      resolve({
        content: [{ type: "text", text: `Failed to start dsh: ${err.message}` }],
        isError: true,
      });
    });

    child.on("close", (code) => {
      clearTimeout(timer);

      let sessionId = args.session_id || null;
      let finalText = "";
      let reason = null;
      let totalInputTokens = 0;
      let totalOutputTokens = 0;
      const textChunks = [];

      for (const line of stdoutBuf.split(/\r?\n/)) {
        const trimmed = line.trim();
        if (!trimmed.startsWith("{")) continue;
        try {
          const ev = JSON.parse(trimmed);
          if (ev.sessionId) sessionId = ev.sessionId;
          if (ev.type === "text" && typeof ev.text === "string") {
            textChunks.push(ev.text);
          } else if (ev.type === "status" && ev.phase === "step_end" && ev.usage) {
            totalInputTokens += ev.usage.inputTokens || 0;
            totalOutputTokens += ev.usage.outputTokens || 0;
          } else if (ev.type === "final") {
            if (typeof ev.text === "string") finalText = ev.text;
            if (ev.reason) reason = ev.reason;
          }
        } catch {
          // Ignore non-JSON diagnostic lines
        }
      }

      const outputText = finalText || textChunks.join("");
      const isError =
        timedOut ||
        code !== 0 ||
        (reason && reason.kind === "error");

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

    child.stdin.write(task);
    child.stdin.end();
  });
}

async function handleRequest(msg) {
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
        serverInfo: { name: "dsh-coder-mcp", version: "1.0.0" },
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
      const args = params?.arguments || {};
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
