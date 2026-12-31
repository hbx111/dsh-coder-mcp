#!/usr/bin/env node
/**
 * Remote HTTP/SSE MCP server wrapping local `dsh --profile headless`.
 * Supports MCP Streamable HTTP (/mcp), Legacy HTTP+SSE (/sse + /messages),
 * and standard MCP OAuth 2.1 (RFC 9728 + RFC 8414 + PKCE + DCR + Refresh Token).
 * Zero external dependencies.
 */

import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import path from "node:path";

const HOST = process.env.MCP_HOST || "127.0.0.1";
const PORT = Number(process.env.MCP_PORT || 3085);
const PUBLIC_BASE_URL = (process.env.MCP_PUBLIC_URL || `http://${HOST}:${PORT}`).replace(/\/+$/, "");
const AUTH_TOKEN = process.env.MCP_AUTH_TOKEN || "";
const OAUTH_CLIENT_ID = process.env.MCP_OAUTH_CLIENT_ID || "dsh-coder";
const OAUTH_CLIENT_SECRET = process.env.MCP_OAUTH_CLIENT_SECRET || "";
const TOKEN_STORE_PATH =
  process.env.MCP_TOKEN_STORE ||
  path.join(process.env.HOME || process.cwd(), ".dsh-coder-mcp", "oauth-store.json");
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
  {
    name: "dsh_start",
    description:
      "异步后台启动 `dsh --profile headless` 任务并立即返回 `job_id`（避免长任务触发网关/客户端超时）。配合 `dsh_poll` 获取进度与结果，`dsh_cancel` 取消任务。",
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
    name: "dsh_poll",
    description:
      "查询异步任务状态（running / completed / failed / timed_out / cancelled）、已运行秒数、最新活动事件摘要以及最终或部分输出。",
    inputSchema: {
      type: "object",
      properties: {
        job_id: {
          type: "string",
          description: "dsh_start 返回的任务 ID。",
        },
        tail_chars: {
          type: "number",
          default: 12000,
          description: "返回输出文本尾部最大字符数（默认 12000，最小 500）。",
        },
      },
      required: ["job_id"],
    },
  },
  {
    name: "dsh_cancel",
    description:
      "向运行中的异步任务发送 SIGTERM（3 秒后 SIGKILL）并标记为 cancelled。",
    inputSchema: {
      type: "object",
      properties: {
        job_id: {
          type: "string",
          description: "dsh_start 返回的任务 ID。",
        },
      },
      required: ["job_id"],
    },
  },
];

// Persistent OAuth store (clients, accessTokens, refreshTokens)
let store = { clients: {}, accessTokens: {}, refreshTokens: {} };
const authCodes = new Map();
const sseSessions = new Map();
const streamableSessions = new Set();

function loadStore() {
  try {
    if (fs.existsSync(TOKEN_STORE_PATH)) {
      const parsed = JSON.parse(fs.readFileSync(TOKEN_STORE_PATH, "utf8"));
      store = {
        clients: parsed.clients || {},
        accessTokens: parsed.accessTokens || {},
        refreshTokens: parsed.refreshTokens || {},
      };
    }
  } catch (err) {
    console.error("Failed to load OAuth store:", err.message);
  }
}

function saveStore() {
  try {
    fs.mkdirSync(path.dirname(TOKEN_STORE_PATH), { recursive: true });
    fs.writeFileSync(TOKEN_STORE_PATH, JSON.stringify(store, null, 2), { mode: 0o600 });
  } catch (err) {
    console.error("Failed to save OAuth store:", err.message);
  }
}

loadStore();

function safeTokenEqual(a, b) {
  if (!a || !b) return false;
  const bufA = Buffer.from(String(a));
  const bufB = Buffer.from(String(b));
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

function getBaseUrl(req) {
  const proto = req.headers["x-forwarded-proto"] || "https";
  const host = req.headers["x-forwarded-host"] || req.headers["host"];
  if (host && !host.startsWith("127.0.0.1") && !host.startsWith("localhost")) {
    return `${proto}://${host}`.replace(/\/+$/, "");
  }
  return PUBLIC_BASE_URL;
}

function validateAccessToken(token) {
  if (!token) return false;
  if (AUTH_TOKEN && safeTokenEqual(token, AUTH_TOKEN)) return true;
  const record = store.accessTokens[token];
  if (!record) return false;
  if (record.expiresAt && Date.now() > record.expiresAt) {
    delete store.accessTokens[token];
    saveStore();
    return false;
  }
  return true;
}

function isAuthorized(req, url) {
  const authHeader = req.headers["authorization"];
  if (typeof authHeader === "string") {
    const match = authHeader.match(/^Bearer\s+(.+)$/i);
    if (match && validateAccessToken(match[1].trim())) {
      return true;
    }
  }
  const apiKeyHeader = req.headers["x-api-key"];
  if (typeof apiKeyHeader === "string" && validateAccessToken(apiKeyHeader.trim())) {
    return true;
  }
  const queryToken = url.searchParams.get("token");
  if (queryToken && validateAccessToken(queryToken)) {
    return true;
  }
  return false;
}

function setCorsHeaders(res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
  res.setHeader(
    "Access-Control-Allow-Headers",
    "Content-Type, Authorization, X-API-Key, Mcp-Session-Id, Mcp-Protocol-Version, Last-Event-ID, Accept"
  );
  res.setHeader("Access-Control-Expose-Headers", "Mcp-Session-Id");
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

const MAX_FINISHED_JOBS = 50;
const MAX_RUNNING_JOBS = 8;
const MAX_RECENT_EVENTS = 15;
const DEFAULT_POLL_TAIL_CHARS = 12000;
const asyncJobs = new Map();
let asyncJobSeq = 0;

function buildDshCliArgs(args) {
  const permissionMode = args.permission_mode || "danger-full-access";
  const approvalPolicy = args.approval_policy || "never";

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
  return cliArgs;
}

function createDshEventState(sessionId) {
  return {
    sessionId: sessionId || null,
    textChunks: [],
    finalText: "",
    reason: null,
    usage: { inputTokens: 0, outputTokens: 0 },
    recentEvents: [],
  };
}

function summarizeDshEvent(ev) {
  if (!ev || typeof ev.type !== "string") return null;
  if (
    ev.type === "tool" ||
    ev.type === "tool_call" ||
    ev.type === "tool_result" ||
    ev.type === "tool_use"
  ) {
    const toolName = ev.name || ev.tool || ev.toolName || ev.tool_name || "unknown";
    return `tool:${String(toolName)}${ev.phase ? `:${ev.phase}` : ""}`;
  }
  if (ev.type === "status") {
    const message = ev.message ? ` - ${String(ev.message).slice(0, 160)}` : "";
    return `status:${ev.phase || "update"}${message}`;
  }
  if (ev.type === "error") {
    const message = ev.message || ev.error?.message || ev.error || "unknown";
    return `error:${String(message).slice(0, 200)}`;
  }
  if (ev.type === "final") {
    return `final:${ev.reason?.kind || "done"}`;
  }
  return null;
}

// Parse one NDJSON event line and update the shared streaming state.
function applyDshEventLine(rawLine, state) {
  const trimmed = String(rawLine || "").trim();
  if (!trimmed.startsWith("{")) return null;
  let ev;
  try {
    ev = JSON.parse(trimmed);
  } catch {
    return null;
  }
  if (ev.sessionId) state.sessionId = ev.sessionId;
  if (ev.type === "text" && typeof ev.text === "string") {
    state.textChunks.push(ev.text);
  } else if (ev.type === "status" && ev.phase === "step_end" && ev.usage) {
    state.usage.inputTokens += ev.usage.inputTokens || 0;
    state.usage.outputTokens += ev.usage.outputTokens || 0;
  } else if (ev.type === "final") {
    if (typeof ev.text === "string") state.finalText = ev.text;
    if (ev.reason) state.reason = ev.reason;
  }
  const summary = summarizeDshEvent(ev);
  if (summary) {
    state.recentEvents.push(summary);
    if (state.recentEvents.length > MAX_RECENT_EVENTS) {
      state.recentEvents.splice(0, state.recentEvents.length - MAX_RECENT_EVENTS);
    }
  }
  return ev;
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

    const cwd = args.cwd || process.env.HOME || process.cwd();
    const timeoutMs = Math.max(5, Number(args.timeout_seconds || 300)) * 1000;
    const cliArgs = buildDshCliArgs(args);
    const state = createDshEventState(args.session_id);

    const child = spawn(DSH_BIN, cliArgs, {
      cwd,
      env: { ...process.env, PATH: `${DEFAULT_PATH}:${process.env.PATH || ""}` },
    });

    let lineRemainder = "";
    let stderrBuf = "";
    let timedOut = false;

    const timer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGTERM");
      setTimeout(() => child.kill("SIGKILL"), 3000);
    }, timeoutMs);

    child.stdout.on("data", (d) => {
      lineRemainder += d.toString();
      const lines = lineRemainder.split(/\r?\n/);
      lineRemainder = lines.pop() || "";
      for (const line of lines) applyDshEventLine(line, state);
    });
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
      if (lineRemainder.trim()) applyDshEventLine(lineRemainder, state);

      const outputText = state.finalText || state.textChunks.join("");
      const isError =
        timedOut ||
        code !== 0 ||
        (state.reason && state.reason.kind === "error");

      const summary = {
        sessionId: state.sessionId,
        cwd,
        exitCode: code,
        timedOut,
        reason: state.reason,
        usage: { ...state.usage },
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

function trimFinishedJobs() {
  const finished = [...asyncJobs.values()].filter((job) => job.status !== "running");
  if (finished.length <= MAX_FINISHED_JOBS) return;
  finished.sort((a, b) => (a.finishedAt || 0) - (b.finishedAt || 0));
  for (const job of finished.slice(0, finished.length - MAX_FINISHED_JOBS)) {
    asyncJobs.delete(job.jobId);
  }
}

function feedDshStdoutChunk(job, chunk) {
  job.lineRemainder += chunk;
  const lines = job.lineRemainder.split(/\r?\n/);
  job.lineRemainder = lines.pop() || "";
  for (const line of lines) applyDshEventLine(line, job.state);
}

function flushDshStdoutRemainder(job) {
  if (job.lineRemainder.trim()) applyDshEventLine(job.lineRemainder, job.state);
  job.lineRemainder = "";
}

function jobOutputText(job) {
  return job.state.finalText || job.state.textChunks.join("");
}

// Starts the job synchronously (spawn + bookkeeping) and returns immediately.
function startDshJob(args = {}) {
  const task = typeof args.task === "string" ? args.task : "";
  if (!task.trim()) {
    return { isError: true, error: "`task` must be a non-empty string." };
  }

  const runningJobs = [...asyncJobs.values()].filter((job) => job.status === "running").length;
  if (runningJobs >= MAX_RUNNING_JOBS) {
    return {
      isError: true,
      error: `Too many running jobs (${runningJobs}/${MAX_RUNNING_JOBS}). Poll or cancel an existing job before starting a new one.`,
    };
  }

  const cwd = args.cwd || process.env.HOME || process.cwd();
  const timeoutMs = Math.max(5, Number(args.timeout_seconds || 300)) * 1000;
  const cliArgs = buildDshCliArgs(args);

  asyncJobSeq += 1;
  const jobId = `job_${Date.now().toString(36)}_${asyncJobSeq.toString(36)}_${crypto
    .randomBytes(3)
    .toString("hex")}`;
  const startedAt = Date.now();
  const job = {
    jobId,
    status: "running",
    cwd,
    startedAt,
    finishedAt: null,
    timeoutMs,
    child: null,
    timer: null,
    exitCode: null,
    timedOut: false,
    exited: false,
    cancelled: false,
    error: null,
    stderr: "",
    lineRemainder: "",
    state: createDshEventState(args.session_id),
  };

  let child;
  try {
    child = spawn(DSH_BIN, cliArgs, {
      cwd,
      env: { ...process.env, PATH: `${DEFAULT_PATH}:${process.env.PATH || ""}` },
    });
  } catch (err) {
    return { isError: true, error: `Failed to start dsh: ${err.message}` };
  }
  job.child = child;

  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (d) => feedDshStdoutChunk(job, d));
  child.stderr.on("data", (d) => {
    job.stderr += d;
    if (job.stderr.length > 200000) job.stderr = job.stderr.slice(-200000);
  });
  child.stdin.on("error", () => {});

  job.timer = setTimeout(() => {
    if (job.exited) return;
    job.timedOut = true;
    if (job.child) {
      job.child.kill("SIGTERM");
      setTimeout(() => {
        if (job.child) job.child.kill("SIGKILL");
      }, 3000).unref?.();
    }
  }, timeoutMs);
  job.timer.unref?.();

  child.on("error", (err) => {
    clearTimeout(job.timer);
    job.exited = true;
    job.error = `Failed to start dsh: ${err.message}`;
    if (job.status === "running") {
      job.status = job.cancelled ? "cancelled" : "failed";
      job.finishedAt = Date.now();
    }
    job.child = null;
    trimFinishedJobs();
  });

  child.on("close", (code) => {
    clearTimeout(job.timer);
    job.exited = true;
    job.child = null;
    flushDshStdoutRemainder(job);
    job.exitCode = code;
    if (job.status !== "cancelled") {
      job.status = job.timedOut
        ? "timed_out"
        : code === 0 && !(job.state.reason && job.state.reason.kind === "error")
          ? "completed"
          : "failed";
    }
    job.finishedAt = Date.now();
    trimFinishedJobs();
  });

  asyncJobs.set(jobId, job);
  try {
    child.stdin.write(task);
    child.stdin.end();
  } catch {
    // Job is already registered; a stdin failure surfaces via the error/close handlers.
  }

  trimFinishedJobs();

  return { jobId, status: "running", cwd, startedAt: new Date(startedAt).toISOString() };
}

function pollDshJob(args = {}) {
  const jobId = typeof args.job_id === "string" ? args.job_id.trim() : "";
  if (!jobId) return { isError: true, error: "`job_id` must be a non-empty string." };

  const job = asyncJobs.get(jobId);
  if (!job) return { isError: true, error: `Unknown job_id: ${jobId}` };

  const requestedTail = Number(args.tail_chars);
  const tailChars =
    Number.isFinite(requestedTail) && requestedTail > 0
      ? Math.max(500, Math.floor(requestedTail))
      : DEFAULT_POLL_TAIL_CHARS;
  const elapsedSeconds = Math.max(
    0,
    Math.round(((job.finishedAt || Date.now()) - job.startedAt) / 1000)
  );
  const outputText = jobOutputText(job);
  const tailOf = (text) => (text.length > tailChars ? text.slice(-tailChars) : text);

  if (job.status === "running") {
    return {
      jobId: job.jobId,
      status: job.status,
      elapsedSeconds,
      sessionId: job.state.sessionId,
      cwd: job.cwd,
      recentEvents: job.state.recentEvents.slice(),
      partialTextTail: tailOf(outputText),
      usage: { ...job.state.usage },
    };
  }

  return {
    jobId: job.jobId,
    status: job.status,
    elapsedSeconds,
    sessionId: job.state.sessionId,
    cwd: job.cwd,
    exitCode: job.exitCode,
    timedOut: job.timedOut,
    reason: job.state.reason,
    usage: { ...job.state.usage },
    text: tailOf(outputText),
    textTruncated: outputText.length > tailChars,
    totalTextLength: outputText.length,
    stderr: job.stderr.trim() || undefined,
    ...(job.error ? { error: job.error } : {}),
  };
}

function cancelDshJob(args = {}) {
  const jobId = typeof args.job_id === "string" ? args.job_id.trim() : "";
  if (!jobId) return { isError: true, error: "`job_id` must be a non-empty string." };

  const job = asyncJobs.get(jobId);
  if (!job) return { isError: true, error: `Unknown job_id: ${jobId}` };

  if (job.status !== "running" || !job.child) {
    return {
      jobId: job.jobId,
      status: job.status,
      note: "Job is not running; nothing to cancel.",
    };
  }

  job.cancelled = true;
  job.status = "cancelled";
  job.finishedAt = Date.now();
  clearTimeout(job.timer);

  const child = job.child;
  job.child = null;

  let exited = false;
  child.once("close", () => {
    exited = true;
  });
  try {
    child.kill("SIGTERM");
  } catch {
    // Process may already be gone.
  }
  setTimeout(() => {
    if (!exited) {
      try {
        child.kill("SIGKILL");
      } catch {
        // Process may already be gone.
      }
    }
  }, 3000).unref?.();

  trimFinishedJobs();
  return { jobId: job.jobId, status: "cancelled" };
}

function asyncJobToolResult(payload) {
  const isError = Boolean(payload && payload.isError);
  const body = isError ? { error: payload.error || "Unknown error" } : payload;
  return {
    content: [{ type: "text", text: JSON.stringify(body, null, 2) }],
    isError,
  };
}

async function handleRpcMessage(msg) {
  if (!msg || typeof msg !== "object") {
    return { jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid Request" } };
  }

  const { id, method, params } = msg;
  if (id === undefined || id === null) {
    return null;
  }

  switch (method) {
    case "initialize": {
      const clientVersion = params?.protocolVersion || "2025-03-26";
      return {
        jsonrpc: "2.0",
        id,
        result: {
          protocolVersion: clientVersion,
          capabilities: { tools: {} },
          serverInfo: { name: "dsh-coder-mcp", version: "1.2.0" },
        },
      };
    }
    case "ping": {
      return { jsonrpc: "2.0", id, result: {} };
    }
    case "tools/list": {
      return { jsonrpc: "2.0", id, result: { tools: TOOLS } };
    }
    case "tools/call": {
      const name = params?.name;
      const args = params?.arguments || {};
      if (name === "dsh_status") {
        return { jsonrpc: "2.0", id, result: await runDshStatus() };
      }
      if (name === "dsh_run") {
        return { jsonrpc: "2.0", id, result: await runDshTask(args) };
      }
      if (name === "dsh_start") {
        return { jsonrpc: "2.0", id, result: asyncJobToolResult(startDshJob(args)) };
      }
      if (name === "dsh_poll") {
        return { jsonrpc: "2.0", id, result: asyncJobToolResult(pollDshJob(args)) };
      }
      if (name === "dsh_cancel") {
        return { jsonrpc: "2.0", id, result: asyncJobToolResult(cancelDshJob(args)) };
      }
      return {
        jsonrpc: "2.0",
        id,
        error: { code: -32601, message: `Unknown tool: ${name}` },
      };
    }
    default: {
      return {
        jsonrpc: "2.0",
        id,
        error: { code: -32601, message: `Method not found: ${method}` },
      };
    }
  }
}

function readRawBody(req, maxBytes = 2 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on("data", (chunk) => {
      size += chunk.length;
      if (size > maxBytes) {
        reject(new Error("Payload too large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

async function readJsonBody(req) {
  const raw = (await readRawBody(req)).trim();
  if (!raw) return null;
  return JSON.parse(raw);
}

function sendJson(res, statusCode, payload, extraHeaders = {}) {
  const body = JSON.stringify(payload);
  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(body),
    ...extraHeaders,
  });
  res.end(body);
}

function sendHtml(res, statusCode, html) {
  res.writeHead(statusCode, {
    "Content-Type": "text/html; charset=utf-8",
    "Content-Length": Buffer.byteLength(html),
    "Cache-Control": "no-store",
  });
  res.end(html);
}

function escapeHtml(s) {
  return String(s || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function renderAuthorizePage({
  clientId,
  redirectUri,
  state,
  codeChallenge,
  codeChallengeMethod,
  scope,
  error,
}) {
  return `<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>授权连接到 dsh-coder MCP</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; background: #0f1117; color: #e5e7eb; display: flex; align-items: center; justify-content: center; min-height: 100vh; margin: 0; padding: 16px; }
    .card { background: #181b23; border: 1px solid #2b303b; border-radius: 14px; max-width: 420px; width: 100%; padding: 24px; box-shadow: 0 12px 32px rgba(0,0,0,0.4); }
    h1 { font-size: 18px; margin: 0 0 8px; }
    p { font-size: 14px; color: #9ca3af; margin: 0 0 16px; line-height: 1.5; }
    .meta { background: #111318; border-radius: 8px; padding: 10px 12px; font-size: 12px; color: #9ca3af; margin-bottom: 16px; word-break: break-all; }
    label { display: block; font-size: 13px; margin-bottom: 6px; color: #d1d5db; }
    input[type="password"] { width: 100%; box-sizing: border-box; padding: 10px 12px; border-radius: 8px; border: 1px solid #374151; background: #0f1117; color: #f9fafb; font-size: 14px; margin-bottom: 14px; }
    button { width: 100%; padding: 11px; border: none; border-radius: 8px; background: #2563eb; color: white; font-size: 14px; font-weight: 600; cursor: pointer; }
    button:hover { background: #1d4ed8; }
    .err { background: #3f1d24; border: 1px solid #991b1b; color: #fecaca; padding: 8px 12px; border-radius: 8px; font-size: 13px; margin-bottom: 14px; }
  </style>
</head>
<body>
  <div class="card">
    <h1>授权访问本机 DSH MCP</h1>
    <p>客户端正在请求通过 OAuth 2.1 连接本机 <code>dsh-coder-mcp</code>（可执行本地 <code>dsh_run</code> / <code>dsh_status</code>）。</p>
    <div class="meta">
      <div><strong>Client ID:</strong> ${escapeHtml(clientId)}</div>
      <div><strong>Scope:</strong> ${escapeHtml(scope || "mcp:tools")}</div>
      <div><strong>Redirect:</strong> ${escapeHtml(redirectUri)}</div>
    </div>
    ${error ? `<div class="err">${escapeHtml(error)}</div>` : ""}
    <form method="POST" action="/oauth/authorize">
      <input type="hidden" name="client_id" value="${escapeHtml(clientId)}" />
      <input type="hidden" name="redirect_uri" value="${escapeHtml(redirectUri)}" />
      <input type="hidden" name="state" value="${escapeHtml(state)}" />
      <input type="hidden" name="code_challenge" value="${escapeHtml(codeChallenge)}" />
      <input type="hidden" name="code_challenge_method" value="${escapeHtml(codeChallengeMethod)}" />
      <input type="hidden" name="scope" value="${escapeHtml(scope)}" />
      <label for="token">输入管理密码 / MCP Token</label>
      <input id="token" name="token" type="password" placeholder="粘贴 MCP_AUTH_TOKEN" required autofocus />
      <button type="submit">确认并授权连接</button>
    </form>
  </div>
</body>
</html>`;
}

function verifyClientCredentials(clientId, clientSecret) {
  if (!clientId) return false;
  if (OAUTH_CLIENT_ID && safeTokenEqual(clientId, OAUTH_CLIENT_ID)) {
    if (!OAUTH_CLIENT_SECRET) return true;
    return safeTokenEqual(clientSecret, OAUTH_CLIENT_SECRET);
  }
  const dyn = store.clients[clientId];
  if (!dyn) return false;
  if (!dyn.client_secret) return true; // public client (none)
  return safeTokenEqual(clientSecret, dyn.client_secret);
}

function issueTokens(clientId, scope) {
  const accessToken = crypto.randomBytes(32).toString("hex");
  const refreshToken = crypto.randomBytes(32).toString("hex");
  const expiresIn = 86400 * 30; // 30 days
  const now = Date.now();
  store.accessTokens[accessToken] = {
    clientId,
    scope: scope || "mcp:tools",
    expiresAt: now + expiresIn * 1000,
  };
  store.refreshTokens[refreshToken] = {
    clientId,
    scope: scope || "mcp:tools",
  };
  saveStore();
  return {
    access_token: accessToken,
    token_type: "Bearer",
    expires_in: expiresIn,
    refresh_token: refreshToken,
    scope: scope || "mcp:tools",
  };
}

async function handleOAuthAuthorizeGet(req, res, url) {
  const clientId = url.searchParams.get("client_id") || "";
  const redirectUri = url.searchParams.get("redirect_uri") || "";
  const state = url.searchParams.get("state") || "";
  const codeChallenge = url.searchParams.get("code_challenge") || "";
  const codeChallengeMethod = url.searchParams.get("code_challenge_method") || "S256";
  const scope = url.searchParams.get("scope") || "mcp:tools";

  if (!redirectUri) {
    sendJson(res, 400, { error: "invalid_request", error_description: "Missing redirect_uri" });
    return;
  }

  sendHtml(
    res,
    200,
    renderAuthorizePage({
      clientId,
      redirectUri,
      state,
      codeChallenge,
      codeChallengeMethod,
      scope,
      error: null,
    })
  );
}

async function handleOAuthAuthorizePost(req, res) {
  const raw = await readRawBody(req);
  const params = new URLSearchParams(raw);
  const clientId = params.get("client_id") || "";
  const redirectUri = params.get("redirect_uri") || "";
  const state = params.get("state") || "";
  const codeChallenge = params.get("code_challenge") || "";
  const codeChallengeMethod = params.get("code_challenge_method") || "S256";
  const scope = params.get("scope") || "mcp:tools";
  const token = (params.get("token") || "").trim();

  if (!safeTokenEqual(token, AUTH_TOKEN)) {
    sendHtml(
      res,
      403,
      renderAuthorizePage({
        clientId,
        redirectUri,
        state,
        codeChallenge,
        codeChallengeMethod,
        scope,
        error: "密码 / Token 不正确，请重试。",
      })
    );
    return;
  }

  const code = crypto.randomBytes(24).toString("hex");
  authCodes.set(code, {
    clientId,
    redirectUri,
    codeChallenge,
    codeChallengeMethod,
    scope,
    expiresAt: Date.now() + 5 * 60 * 1000,
  });

  const target = new URL(redirectUri);
  target.searchParams.set("code", code);
  if (state) target.searchParams.set("state", state);

  res.writeHead(302, { Location: target.toString() });
  res.end();
}

async function handleOAuthToken(req, res) {
  const raw = await readRawBody(req);
  const contentType = String(req.headers["content-type"] || "");
  let params;
  if (contentType.includes("application/json")) {
    const obj = JSON.parse(raw || "{}");
    params = new URLSearchParams(obj);
  } else {
    params = new URLSearchParams(raw);
  }

  let clientId = params.get("client_id") || "";
  let clientSecret = params.get("client_secret") || "";

  const authHeader = req.headers["authorization"];
  if (typeof authHeader === "string" && authHeader.startsWith("Basic ")) {
    const decoded = Buffer.from(authHeader.slice(6), "base64").toString("utf8");
    const idx = decoded.indexOf(":");
    if (idx >= 0) {
      clientId = decodeURIComponent(decoded.slice(0, idx));
      clientSecret = decodeURIComponent(decoded.slice(idx + 1));
    }
  }

  const grantType = params.get("grant_type") || "";

  if (grantType === "authorization_code") {
    const code = params.get("code") || "";
    const redirectUri = params.get("redirect_uri") || "";
    const codeVerifier = params.get("code_verifier") || "";

    const record = authCodes.get(code);
    authCodes.delete(code);

    if (!record || Date.now() > record.expiresAt) {
      sendJson(res, 400, { error: "invalid_grant", error_description: "Invalid or expired code" });
      return;
    }
    if (record.redirectUri && redirectUri && record.redirectUri !== redirectUri) {
      sendJson(res, 400, { error: "invalid_grant", error_description: "redirect_uri mismatch" });
      return;
    }
    if (record.clientId && clientId && record.clientId !== clientId) {
      sendJson(res, 400, { error: "invalid_client", error_description: "client_id mismatch" });
      return;
    }
    const effectiveClientId = clientId || record.clientId;
    if (!verifyClientCredentials(effectiveClientId, clientSecret)) {
      sendJson(res, 401, { error: "invalid_client", error_description: "Client authentication failed" });
      return;
    }
    if (record.codeChallenge) {
      if (!codeVerifier) {
        sendJson(res, 400, { error: "invalid_grant", error_description: "Missing code_verifier" });
        return;
      }
      if (record.codeChallengeMethod === "S256") {
        const expected = crypto.createHash("sha256").update(codeVerifier).digest("base64url");
        if (expected !== record.codeChallenge) {
          sendJson(res, 400, { error: "invalid_grant", error_description: "PKCE verification failed" });
          return;
        }
      } else if (codeVerifier !== record.codeChallenge) {
        sendJson(res, 400, { error: "invalid_grant", error_description: "PKCE verification failed" });
        return;
      }
    }

    sendJson(res, 200, issueTokens(effectiveClientId, record.scope), {
      "Cache-Control": "no-store",
      Pragma: "no-cache",
    });
    return;
  }

  if (grantType === "refresh_token") {
    const rt = params.get("refresh_token") || "";
    const record = store.refreshTokens[rt];
    if (!record) {
      sendJson(res, 400, { error: "invalid_grant", error_description: "Invalid refresh_token" });
      return;
    }
    if (!verifyClientCredentials(clientId || record.clientId, clientSecret)) {
      sendJson(res, 401, { error: "invalid_client", error_description: "Client authentication failed" });
      return;
    }
    delete store.refreshTokens[rt];
    sendJson(res, 200, issueTokens(record.clientId, record.scope), {
      "Cache-Control": "no-store",
      Pragma: "no-cache",
    });
    return;
  }

  sendJson(res, 400, { error: "unsupported_grant_type" });
}

async function handleOAuthRegister(req, res) {
  let body;
  try {
    body = (await readJsonBody(req)) || {};
  } catch {
    sendJson(res, 400, { error: "invalid_client_metadata" });
    return;
  }
  const clientId = `dyn_${crypto.randomBytes(12).toString("hex")}`;
  const authMethod = body.token_endpoint_auth_method || "client_secret_post";
  const clientSecret = authMethod === "none" ? undefined : crypto.randomBytes(24).toString("hex");
  const clientData = {
    client_id: clientId,
    ...(clientSecret ? { client_secret: clientSecret } : {}),
    client_id_issued_at: Math.floor(Date.now() / 1000),
    client_secret_expires_at: 0,
    redirect_uris: Array.isArray(body.redirect_uris) ? body.redirect_uris : [],
    grant_types: Array.isArray(body.grant_types) ? body.grant_types : ["authorization_code", "refresh_token"],
    response_types: Array.isArray(body.response_types) ? body.response_types : ["code"],
    token_endpoint_auth_method: authMethod,
    client_name: body.client_name || "MCP Client",
  };
  store.clients[clientId] = clientData;
  saveStore();
  sendJson(res, 201, clientData);
}

async function handleStreamablePost(req, res) {
  let body;
  try {
    body = await readJsonBody(req);
  } catch (err) {
    sendJson(res, 400, {
      jsonrpc: "2.0",
      id: null,
      error: { code: -32700, message: `Parse error: ${err.message}` },
    });
    return;
  }

  const messages = Array.isArray(body) ? body : [body];
  const hasRequests = messages.some((m) => m && m.id !== undefined && m.id !== null);
  const isInitialize = messages.some((m) => m && m.method === "initialize");

  let sessionId = req.headers["mcp-session-id"];
  if (isInitialize && !sessionId) {
    sessionId = crypto.randomUUID();
    streamableSessions.add(sessionId);
  }

  if (!hasRequests) {
    for (const m of messages) {
      await handleRpcMessage(m);
    }
    const headers = sessionId ? { "Mcp-Session-Id": sessionId } : {};
    res.writeHead(202, headers);
    res.end();
    return;
  }

  const accept = String(req.headers["accept"] || "");
  const wantsSse = accept.includes("text/event-stream");
  const isLongToolCall = messages.some(
    (m) => m && m.method === "tools/call" && m.params?.name === "dsh_run"
  );

  if (wantsSse && isLongToolCall) {
    const headers = {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    };
    if (sessionId) headers["Mcp-Session-Id"] = sessionId;
    res.writeHead(200, headers);

    const keepalive = setInterval(() => {
      if (!res.writableEnded) res.write(": keepalive\n\n");
    }, 15000);

    try {
      const results = [];
      for (const m of messages) {
        const r = await handleRpcMessage(m);
        if (r !== null) results.push(r);
      }
      clearInterval(keepalive);
      if (!res.writableEnded) {
        const payload = Array.isArray(body) ? results : results[0];
        res.write(`event: message\ndata: ${JSON.stringify(payload)}\n\n`);
        res.end();
      }
    } catch (err) {
      clearInterval(keepalive);
      if (!res.writableEnded) {
        const errPayload = {
          jsonrpc: "2.0",
          id: messages[0]?.id ?? null,
          error: { code: -32603, message: err?.message || String(err) },
        };
        res.write(`event: message\ndata: ${JSON.stringify(errPayload)}\n\n`);
        res.end();
      }
    }
    return;
  }

  const results = [];
  for (const m of messages) {
    const r = await handleRpcMessage(m);
    if (r !== null) results.push(r);
  }
  const extraHeaders = sessionId ? { "Mcp-Session-Id": sessionId } : {};
  sendJson(res, 200, Array.isArray(body) ? results : results[0], extraHeaders);
}

function handleStreamableGet(req, res) {
  const sessionId = req.headers["mcp-session-id"] || crypto.randomUUID();
  streamableSessions.add(sessionId);
  res.writeHead(200, {
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-cache, no-transform",
    Connection: "keep-alive",
    "Mcp-Session-Id": sessionId,
    "X-Accel-Buffering": "no",
  });
  res.write(": connected\n\n");
  const keepalive = setInterval(() => {
    if (!res.writableEnded) res.write(": keepalive\n\n");
  }, 20000);
  req.on("close", () => clearInterval(keepalive));
}

function handleLegacySse(req, res, url) {
  const sessionId = crypto.randomUUID();
  const queryToken = url.searchParams.get("token");
  const endpoint = queryToken
    ? `/messages?sessionId=${sessionId}&token=${encodeURIComponent(queryToken)}`
    : `/messages?sessionId=${sessionId}`;

  res.writeHead(200, {
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-cache, no-transform",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no",
  });
  res.write(`event: endpoint\ndata: ${endpoint}\n\n`);

  const keepalive = setInterval(() => {
    if (!res.writableEnded) res.write(": keepalive\n\n");
  }, 20000);
  sseSessions.set(sessionId, { res, keepalive });
  req.on("close", () => {
    clearInterval(keepalive);
    sseSessions.delete(sessionId);
  });
}

async function handleLegacyMessage(req, res, url) {
  const sessionId = url.searchParams.get("sessionId");
  const session = sessionId ? sseSessions.get(sessionId) : null;
  if (!session || session.res.writableEnded) {
    sendJson(res, 404, { error: "Unknown or closed SSE session" });
    return;
  }

  let body;
  try {
    body = await readJsonBody(req);
  } catch (err) {
    sendJson(res, 400, {
      jsonrpc: "2.0",
      id: null,
      error: { code: -32700, message: `Parse error: ${err.message}` },
    });
    return;
  }

  res.writeHead(202, { "Content-Type": "application/json; charset=utf-8" });
  res.end(JSON.stringify({ accepted: true }));

  const messages = Array.isArray(body) ? body : [body];
  for (const m of messages) {
    try {
      const reply = await handleRpcMessage(m);
      if (reply !== null && !session.res.writableEnded) {
        session.res.write(`event: message\ndata: ${JSON.stringify(reply)}\n\n`);
      }
    } catch (err) {
      if (m?.id !== undefined && m?.id !== null && !session.res.writableEnded) {
        const errReply = {
          jsonrpc: "2.0",
          id: m.id,
          error: { code: -32603, message: err?.message || String(err) },
        };
        session.res.write(`event: message\ndata: ${JSON.stringify(errReply)}\n\n`);
      }
    }
  }
}

if (!AUTH_TOKEN) {
  console.error("FATAL: MCP_AUTH_TOKEN environment variable must be set.");
  process.exit(1);
}

const server = http.createServer(async (req, res) => {
  setCorsHeaders(res);

  if (req.method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }

  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  const baseUrl = getBaseUrl(req);

  if (req.method === "GET" && url.pathname === "/health") {
    sendJson(res, 200, { ok: true, service: "dsh-coder-mcp-http" });
    return;
  }

  // OAuth 2.1 Protected Resource Metadata (RFC 9728)
  if (
    req.method === "GET" &&
    (url.pathname === "/.well-known/oauth-protected-resource" ||
      url.pathname === "/.well-known/oauth-protected-resource/mcp")
  ) {
    sendJson(res, 200, {
      resource: `${baseUrl}/mcp`,
      authorization_servers: [baseUrl],
      bearer_methods_supported: ["header"],
      scopes_supported: ["mcp:tools"],
    });
    return;
  }

  // OAuth 2.1 Authorization Server Metadata (RFC 8414 & OIDC fallback)
  if (
    req.method === "GET" &&
    (url.pathname === "/.well-known/oauth-authorization-server" ||
      url.pathname === "/.well-known/openid-configuration")
  ) {
    sendJson(res, 200, {
      issuer: baseUrl,
      authorization_endpoint: `${baseUrl}/oauth/authorize`,
      token_endpoint: `${baseUrl}/oauth/token`,
      registration_endpoint: `${baseUrl}/oauth/register`,
      response_types_supported: ["code"],
      grant_types_supported: ["authorization_code", "refresh_token"],
      code_challenge_methods_supported: ["S256"],
      token_endpoint_auth_methods_supported: ["client_secret_post", "client_secret_basic", "none"],
      scopes_supported: ["mcp:tools"],
    });
    return;
  }

  // OAuth 2.1 endpoints
  if (url.pathname === "/oauth/authorize") {
    if (req.method === "GET") {
      await handleOAuthAuthorizeGet(req, res, url);
      return;
    }
    if (req.method === "POST") {
      await handleOAuthAuthorizePost(req, res);
      return;
    }
  }
  if (req.method === "POST" && url.pathname === "/oauth/token") {
    await handleOAuthToken(req, res);
    return;
  }
  if (req.method === "POST" && url.pathname === "/oauth/register") {
    await handleOAuthRegister(req, res);
    return;
  }

  // Protected MCP endpoints
  if (!isAuthorized(req, url)) {
    res.writeHead(401, {
      "Content-Type": "application/json; charset=utf-8",
      "WWW-Authenticate": `Bearer resource_metadata="${baseUrl}/.well-known/oauth-protected-resource"`,
    });
    res.end(JSON.stringify({ error: "Unauthorized" }));
    return;
  }

  if (url.pathname === "/mcp" || url.pathname === "/") {
    if (req.method === "POST") {
      await handleStreamablePost(req, res);
      return;
    }
    if (req.method === "GET") {
      handleStreamableGet(req, res);
      return;
    }
    if (req.method === "DELETE") {
      const sid = req.headers["mcp-session-id"];
      if (sid) streamableSessions.delete(sid);
      res.writeHead(204);
      res.end();
      return;
    }
  }

  if (req.method === "GET" && url.pathname === "/sse") {
    handleLegacySse(req, res, url);
    return;
  }
  if (req.method === "POST" && url.pathname === "/messages") {
    await handleLegacyMessage(req, res, url);
    return;
  }

  sendJson(res, 404, { error: "Not found" });
});

server.requestTimeout = 0;
server.headersTimeout = 60000;
server.keepAliveTimeout = 65000;

server.listen(PORT, HOST, () => {
  console.log(`dsh-coder-mcp HTTP/SSE + OAuth 2.1 listening on http://${HOST}:${PORT}`);
});
