#!/usr/bin/env node
// dsh-coder-mcp — 零依赖 MCP 服务端（Streamable HTTP, v2.0.0）
//
// 基于 dsh-la-mcp v1.2.0 演进而来；因相对旧版 OAuth 2.1 / Legacy SSE 存在不兼容变更，版本升至 2.0.0。
//
// 端点：
//   POST /mcp                  Authorization: Bearer <token>
//   POST /t/<token>/mcp        路径携带 token（适配没有自定义 header 栏的客户端）
//   DELETE /mcp | /t/<token>/mcp
//   OPTIONS /mcp | /t/<token>/mcp
//   GET|HEAD /healthz          存活探测（无需鉴权，只返回 ok）
//
// 工具：dsh_status / dsh_run / dsh_start / dsh_poll / dsh_cancel
// 只使用 Node.js 内置模块，推荐 Node ^22.19.0 或 >=24.0.0。

import http from "node:http";
import { spawn, execFile } from "node:child_process";
import crypto from "node:crypto";
import os from "node:os";
import fs from "node:fs";
import path from "node:path";

const VERSION = "2.0.0";
const SERVER_NAME = (process.env.MCP_SERVER_NAME || "dsh-coder-mcp").trim() || "dsh-coder-mcp";

function parseIntEnv(name, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return fallback;
  const n = Number(raw.trim());
  if (!Number.isInteger(n) || n < min || n > max) {
    console.error(`${SERVER_NAME}: 环境变量 ${name}=${JSON.stringify(raw)} 无效，需为 ${min}..${max} 的整数`);
    process.exit(1);
  }
  return n;
}

function parsePortEnv() {
  const raw = process.env.PORT !== undefined && process.env.PORT.trim() !== ""
    ? process.env.PORT
    : process.env.MCP_PORT;
  if (raw === undefined || raw.trim() === "") return 7864;
  const n = Number(raw.trim());
  if (!Number.isInteger(n) || n < 1 || n > 65535) {
    console.error(`${SERVER_NAME}: 端口环境变量无效: ${JSON.stringify(raw)}（需为 1..65535 的整数）`);
    process.exit(1);
  }
  return n;
}

// 简易引号感知参数拆分（支持单/双引号与反斜杠转义）
function parseArgsString(str) {
  const out = [];
  if (!str) return out;
  let cur = "";
  let quote = null;
  let tokenStarted = false;
  for (let i = 0; i < str.length; i++) {
    const ch = str[i];
    if (quote) {
      if (ch === "\\" && quote === '"' && i + 1 < str.length) {
        cur += str[++i];
      } else if (ch === quote) {
        quote = null;
      } else {
        cur += ch;
      }
      continue;
    }
    if (ch === "\\" && i + 1 < str.length) {
      cur += str[++i];
      tokenStarted = true;
    } else if (ch === "'" || ch === '"') {
      quote = ch;
      tokenStarted = true;
    } else if (/\s/.test(ch)) {
      if (tokenStarted) {
        out.push(cur);
        cur = "";
        tokenStarted = false;
      }
    } else {
      cur += ch;
      tokenStarted = true;
    }
  }
  if (quote) {
    throw new Error("DSH_EXTRA_ARGS 存在未闭合的引号");
  }
  if (tokenStarted) out.push(cur);
  return out;
}

const PORT = parsePortEnv();
const HOST = (process.env.HOST?.trim() || process.env.MCP_HOST?.trim() || "127.0.0.1");
const TOKEN = process.env.DSH_MCP_TOKEN?.trim() || process.env.MCP_AUTH_TOKEN?.trim() || "";
const DSH_BIN = process.env.DSH_BIN?.trim() || "dsh";
const DEFAULT_CWD = process.env.DSH_DEFAULT_CWD?.trim() || os.homedir();
const RESUME_FLAG = process.env.DSH_RESUME_FLAG?.trim() || "--session-id";
let EXTRA_ARGS;
try {
  EXTRA_ARGS = parseArgsString(process.env.DSH_EXTRA_ARGS || "");
} catch (err) {
  console.error(`${SERVER_NAME}: ${err.message}`);
  process.exit(1);
}
const MAX_JOBS = parseIntEnv("DSH_MCP_MAX_JOBS", 4, { min: 1, max: 64 });
const JOBS_DIR = process.env.DSH_JOBS_DIR?.trim() || path.join(os.homedir(), ".dsh-coder-mcp", "jobs");
const JOB_MAX_SEC = parseIntEnv("DSH_JOB_MAX_SEC", 1800, { min: 1, max: 86400 });
const CORS_ORIGIN = process.env.DSH_CORS_ORIGIN?.trim() || "";

const ALLOWED_CWDS = (process.env.DSH_ALLOWED_CWDS || "")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean)
  .map((dir) => {
    try {
      return fs.realpathSync(dir);
    } catch {
      return path.resolve(dir);
    }
  });

const EXTRA_PASS_ENV = new Set(
  (process.env.DSH_PASS_ENV || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
);

const MAX_OUTPUT = 128 * 1024; // stderr 原始输出上限（UTF-16 code units，保留尾部）
const MAX_TEXT = 128 * 1024; // final 回答文本上限（UTF-16 code units，保留尾部）
const MAX_BODY = 2 * 1024 * 1024; // HTTP 请求体上限（字节）
const MAX_JOB_FILE_BYTES = 5 * 1024 * 1024; // 启动读取单个历史任务文件上限
const MAX_LINE_BUF = 256 * 1024; // 单行 NDJSON 缓存上限
const MAX_BATCH = 20; // JSON-RPC batch 数组上限
const MAX_STEPS = 200; // 内存中保留的工具调用轨迹条数上限
const MAX_FINISHED_JOBS = 50; // 保留的已完成任务数（内存 + 磁盘）
const DEFAULT_RECENT_TOOLS = 5; // dsh_poll 默认返回的最近工具调用条数
const DEFAULT_RUN_TIMEOUT_SEC = 35; // dsh_run 默认等待秒数
const MIN_RUN_TIMEOUT_SEC = 5;
const MAX_RUN_TIMEOUT_SEC = 600;
const KILL_GRACE_MS = 5000;
const SHUTDOWN_SIGKILL_MS = 2000;
const SHUTDOWN_WAIT_MS = 3500;
const PROTOCOL_VERSIONS = ["2025-11-25", "2025-06-18", "2025-03-26"];
const JOB_ID_RE = /^[0-9a-f]{12}$/;
const SESSION_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

// 永远禁止透传给子进程的敏感变量
const SCRUB_ENV_KEYS = new Set([
  "DSH_MCP_TOKEN",
  "MCP_AUTH_TOKEN",
  "MCP_OAUTH_CLIENT_SECRET",
  "DEEPSEEK_API_KEY",
]);

// 子进程环境变量白名单（按需可通过 DSH_PASS_ENV 额外放行）
const SAFE_ENV_KEYS = new Set([
  "HOME",
  "USER",
  "LOGNAME",
  "SHELL",
  "PATH",
  "LANG",
  "LANGUAGE",
  "TERM",
  "COLORTERM",
  "TMPDIR",
  "TEMP",
  "TMP",
  "TZ",
  "EDITOR",
  "VISUAL",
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

if (!TOKEN) {
  console.error(`${SERVER_NAME}: DSH_MCP_TOKEN (or MCP_AUTH_TOKEN) 为空，拒绝启动`);
  process.exit(1);
}

const log = (...args) => console.error(new Date().toISOString(), ...args);

if (TOKEN.length < 24) {
  log(`警告：DSH_MCP_TOKEN 长度仅 ${TOKEN.length} 字符，建议至少使用 24+ 字符的高熵随机值`);
}

const TOKEN_DIGEST = crypto.createHash("sha256").update(TOKEN, "utf8").digest();
const jobs = new Map();
let shuttingDown = false;

function tail(str, max) {
  if (max <= 0) return "";
  const s = typeof str === "string" ? str : String(str ?? "");
  if (s.length <= max) return s;
  let sliced = s.slice(-max);
  // 跳过被截断的 UTF-16 低代理项，避免产出孤立代理字符
  const firstCode = sliced.charCodeAt(0);
  if (firstCode >= 0xdc00 && firstCode <= 0xdfff) {
    sliced = sliced.slice(1);
  }
  return "…[truncated]\n" + sliced;
}

function head(str, max) {
  if (max <= 0) return "";
  const s = typeof str === "string" ? str : String(str ?? "");
  if (s.length <= max) return s;
  let sliced = s.slice(0, max);
  const lastCode = sliced.charCodeAt(sliced.length - 1);
  if (lastCode >= 0xd800 && lastCode <= 0xdbff) {
    sliced = sliced.slice(0, -1);
  }
  return sliced + "…[truncated]";
}

function sanitizeForLog(val, max = 80) {
  return String(val ?? "")
    .replace(/[\x00-\x1f\x7f]/g, "?")
    .slice(0, max);
}

// 比较 SHA-256 摘要，消除长度侧信道
function tokenMatches(candidate) {
  if (typeof candidate !== "string" || candidate.length === 0) return false;
  const digest = crypto.createHash("sha256").update(candidate, "utf8").digest();
  return crypto.timingSafeEqual(digest, TOKEN_DIGEST);
}

function parseAuthorization(req) {
  const header = req.headers.authorization;
  if (header === undefined) return { present: false, token: "" };
  if (typeof header !== "string") return { present: true, token: "" };
  const m = /^Bearer[ \t]+(\S+)$/i.exec(header.trim());
  return { present: true, token: m ? m[1] : "" };
}

function isPlainObject(v) {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

function isPathInside(target, base) {
  const rel = path.relative(base, target);
  return rel === "" || (!rel.startsWith("..") && !path.isAbsolute(rel));
}

function resolveValidatedCwd(requested) {
  const raw = requested === undefined ? DEFAULT_CWD : requested;
  if (typeof raw !== "string" || raw.trim() === "" || raw.includes("\0")) {
    throw new Error("cwd 必须为非空字符串且不能包含 NUL 字节");
  }
  if (raw.startsWith("-")) {
    throw new Error("cwd 不能以 '-' 开头");
  }
  let resolved;
  try {
    resolved = fs.realpathSync(raw);
  } catch {
    throw new Error("cwd 不存在或无法访问");
  }
  let st;
  try {
    st = fs.statSync(resolved);
  } catch {
    throw new Error("cwd 无法读取状态");
  }
  if (!st.isDirectory()) {
    throw new Error("cwd 不是目录");
  }
  if (ALLOWED_CWDS.length > 0 && !ALLOWED_CWDS.some((base) => isPathInside(resolved, base))) {
    throw new Error("cwd 不在允许的目录范围内");
  }
  return resolved;
}

// ---------------------------------------------------------------------------
// 任务落盘持久化（JOBS_DIR/<job_id>.json）
// ---------------------------------------------------------------------------

const O_NOFOLLOW = fs.constants.O_NOFOLLOW || 0;
let persistOk = false;

function ensureSafeJobsDir() {
  if (fs.existsSync(JOBS_DIR)) {
    const lst = fs.lstatSync(JOBS_DIR);
    if (lst.isSymbolicLink() || !lst.isDirectory()) {
      throw new Error("JOBS_DIR 不能是符号链接或非目录");
    }
  } else {
    fs.mkdirSync(JOBS_DIR, { recursive: true, mode: 0o700 });
  }
  const lst = fs.lstatSync(JOBS_DIR);
  if (lst.isSymbolicLink() || !lst.isDirectory()) {
    throw new Error("JOBS_DIR 校验失败");
  }
  fs.chmodSync(JOBS_DIR, 0o700);
}

try {
  ensureSafeJobsDir();
  persistOk = true;
} catch (err) {
  log(`jobs 目录 ${JOBS_DIR} 不可用，持久化已禁用: ${err.message}`);
}

function jobFile(id) {
  if (!JOB_ID_RE.test(id)) throw new Error(`非法 job_id: ${sanitizeForLog(id)}`);
  return path.join(JOBS_DIR, `${id}.json`);
}

function elapsedSec(job) {
  const start = Date.parse(job.startedAt || "") || Date.now();
  const end = job.finishedAt ? Date.parse(job.finishedAt) || Date.now() : Date.now();
  return Math.max(0, Math.round((end - start) / 100) / 10);
}

function snapshotJob(job) {
  const s = job.state;
  return {
    schema: 1,
    job_id: job.id,
    status: job.status,
    exit_code: job.exitCode ?? null,
    session_id: s.sessionId ?? job.sessionId ?? null,
    cwd: job.cwd,
    prompt_preview: job.promptPreview,
    started_at: job.startedAt,
    finished_at: job.finishedAt ?? null,
    elapsed_sec: elapsedSec(job),
    tool_calls_count: s.totalSteps,
    reply: s.finalText !== null ? s.finalText : s.fallbackText || null,
    finish_reason: s.finishReason ?? null,
    finish_signal: s.finishSignal ?? null,
    usage: s.usage ?? null,
    error: s.error ?? null,
    tool_calls: s.steps,
    stderr_tail: tail(job.stderr || "", 3000),
    raw_tail: tail(s.rawLines || "", 1500),
    saved_at: new Date().toISOString(),
  };
}

function safeUnlinkJobFile(filePath) {
  try {
    const lst = fs.lstatSync(filePath);
    if (lst.isFile() && !lst.isSymbolicLink()) {
      fs.unlinkSync(filePath);
    }
  } catch {
    /* ignore */
  }
}

// 原子写：以 wx|O_NOFOLLOW 创建唯一临时文件再 rename
function persistJob(job, { prune = true } = {}) {
  if (!persistOk) return;
  let file;
  try {
    file = jobFile(job.id);
  } catch (err) {
    log(`persist job 失败: ${err.message}`);
    return;
  }
  const tmp = `${file}.${process.pid}.${crypto.randomBytes(4).toString("hex")}.tmp`;
  let fd;
  try {
    const payload = JSON.stringify(snapshotJob(job));
    fd = fs.openSync(
      tmp,
      fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_EXCL | O_NOFOLLOW,
      0o600
    );
    fs.writeFileSync(fd, payload, "utf8");
    fs.closeSync(fd);
    fd = undefined;
    fs.renameSync(tmp, file);
  } catch (err) {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {
        /* ignore */
      }
    }
    safeUnlinkJobFile(tmp);
    log(`persist job ${job.id} 失败: ${err.message}`);
    return;
  }
  if (prune) pruneJobFiles();
}

// 磁盘上只保留最近的 MAX_FINISHED_JOBS 个已完成任务文件（不计运行中的任务）
function pruneJobFiles() {
  if (!persistOk) return;
  let files;
  try {
    files = fs.readdirSync(JOBS_DIR).filter((f) => f.endsWith(".json"));
  } catch {
    return;
  }
  const finishedEntries = [];
  for (const f of files) {
    const id = f.slice(0, -5);
    if (!JOB_ID_RE.test(id)) continue;
    const live = jobs.get(id);
    if (live && live.status === "running") continue;
    const full = path.join(JOBS_DIR, f);
    try {
      const lst = fs.lstatSync(full);
      if (!lst.isFile() || lst.isSymbolicLink()) continue;
      finishedEntries.push({
        full,
        t: live ? (Date.parse(live.startedAt || "") || 0) : -1,
      });
    } catch {
      /* ignore */
    }
  }
  if (finishedEntries.length <= MAX_FINISHED_JOBS) return;
  finishedEntries.sort((a, b) => b.t - a.t);
  for (const { full } of finishedEntries.slice(MAX_FINISHED_JOBS)) {
    safeUnlinkJobFile(full);
  }
}

function cleanupStaleTmpFiles() {
  if (!persistOk) return;
  try {
    for (const f of fs.readdirSync(JOBS_DIR)) {
      if (f.endsWith(".tmp")) safeUnlinkJobFile(path.join(JOBS_DIR, f));
    }
  } catch {
    /* ignore */
  }
}

// 启动时把历史任务读回内存；上次残留的 running 一律标记为 interrupted 并写回
function loadPersistedJobs() {
  if (!persistOk) return;
  cleanupStaleTmpFiles();
  let files;
  try {
    files = fs.readdirSync(JOBS_DIR).filter((f) => f.endsWith(".json"));
  } catch {
    return;
  }
  const loaded = [];
  const O_NONBLOCK = fs.constants.O_NONBLOCK || 0;
  for (const f of files) {
    const baseId = f.slice(0, -5);
    if (!JOB_ID_RE.test(baseId)) {
      log(`跳过非法任务文件名: ${sanitizeForLog(f)}`);
      continue;
    }
    const full = path.join(JOBS_DIR, f);
    let fd;
    try {
      fd = fs.openSync(full, fs.constants.O_RDONLY | O_NOFOLLOW | O_NONBLOCK);
      const fst = fs.fstatSync(fd);
      if (!fst.isFile() || fst.size > MAX_JOB_FILE_BYTES) {
        log(`跳过异常任务文件: ${sanitizeForLog(f)}`);
        continue;
      }
      const data = JSON.parse(fs.readFileSync(fd, "utf8"));
      if (!isPlainObject(data) || data.job_id !== baseId) {
        log(`跳过 job_id 不匹配的任务文件: ${sanitizeForLog(f)}`);
        continue;
      }
      loaded.push(data);
    } catch (err) {
      log(`跳过损坏的任务文件 ${sanitizeForLog(f)}: ${err.message}`);
    } finally {
      if (fd !== undefined) {
        try {
          fs.closeSync(fd);
        } catch {
          /* ignore */
        }
      }
    }
  }
  loaded.sort((a, b) => (Date.parse(a.started_at || "") || 0) - (Date.parse(b.started_at || "") || 0));
  let interrupted = 0;
  for (const data of loaded.slice(-MAX_FINISHED_JOBS)) {
    const state = newState();
    state.sessionId = typeof data.session_id === "string" ? data.session_id : null;
    state.finalText = typeof data.reply === "string" ? data.reply : null;
    state.finishReason = data.finish_reason ?? null;
    state.finishSignal = typeof data.finish_signal === "string" ? data.finish_signal : null;
    state.usage = isPlainObject(data.usage) ? data.usage : null;
    state.error = data.error ?? null;
    state.steps = Array.isArray(data.tool_calls) ? data.tool_calls : [];
    state.totalSteps =
      typeof data.tool_calls_count === "number" && Number.isFinite(data.tool_calls_count)
        ? data.tool_calls_count
        : state.steps.length;
    state.rawLines = typeof data.raw_tail === "string" ? data.raw_tail : "";
    const job = {
      id: data.job_id,
      status: typeof data.status === "string" ? data.status : "unknown",
      cwd: typeof data.cwd === "string" ? data.cwd : DEFAULT_CWD,
      promptPreview: typeof data.prompt_preview === "string" ? data.prompt_preview : "",
      sessionId: typeof data.session_id === "string" ? data.session_id : null,
      startedAt: typeof data.started_at === "string" ? data.started_at : null,
      finishedAt: typeof data.finished_at === "string" ? data.finished_at : null,
      exitCode: typeof data.exit_code === "number" ? data.exit_code : null,
      stderr: typeof data.stderr_tail === "string" ? data.stderr_tail : "",
      state,
      child: null,
      watchdog: null,
      killTimer: null,
      restored: true,
    };
    if (job.status === "running") {
      job.status = "interrupted";
      job.finishedAt = job.finishedAt || new Date().toISOString();
      if (!job.state.error) {
        job.state.error = { message: "服务重启时该任务仍在运行，已标记为 interrupted（进程可能已被回收）" };
      }
      interrupted++;
      persistJob(job, { prune: false });
    }
    jobs.set(job.id, job);
  }
  pruneJobFiles();
  log(`已从 ${JOBS_DIR} 加载 ${jobs.size} 条历史任务（其中 ${interrupted} 条标记为 interrupted）`);
}

// ---------------------------------------------------------------------------
// 任务管理
// ---------------------------------------------------------------------------

function buildArgs(sessionId) {
  const args = ["--profile", "headless", "--json", ...EXTRA_ARGS];
  if (sessionId !== undefined && sessionId !== null && sessionId !== "") {
    if (typeof sessionId !== "string" || !SESSION_ID_RE.test(sessionId)) {
      throw new Error("session_id 格式非法");
    }
    args.push(RESUME_FLAG, sessionId);
  }
  args.push("-"); // prompt 从 stdin 读取
  return args;
}

// 子进程环境：基于显式白名单构造，强制剔除敏感变量
function childEnv() {
  const env = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v === undefined) continue;
    if (SCRUB_ENV_KEYS.has(k)) continue;
    if (SAFE_ENV_KEYS.has(k) || k.startsWith("LC_") || k.startsWith("XDG_") || EXTRA_PASS_ENV.has(k)) {
      env[k] = v;
    }
  }
  const rawParts = (env.PATH || "")
    .split(path.delimiter)
    .filter((p) => p && path.isAbsolute(p));
  if (rawParts.length === 0) {
    rawParts.push("/usr/local/bin", "/usr/bin", "/bin");
  }
  const extraDirs = [path.resolve(path.dirname(process.execPath))];
  if (path.isAbsolute(DSH_BIN)) {
    extraDirs.push(path.resolve(path.dirname(DSH_BIN)));
  }
  for (const dir of extraDirs) {
    const normalized = rawParts.map((p) => path.resolve(p));
    if (!normalized.includes(dir)) {
      rawParts.push(dir);
    }
  }
  env.PATH = rawParts.join(path.delimiter);
  return env;
}

function runningCount() {
  let n = 0;
  for (const job of jobs.values()) if (job.status === "running") n++;
  return n;
}

function pruneJobs() {
  let finished = 0;
  for (const job of jobs.values()) if (job.status !== "running") finished++;
  for (const [id, job] of jobs) {
    if (finished <= MAX_FINISHED_JOBS) break;
    if (job.status === "running") continue;
    jobs.delete(id);
    finished--;
    try {
      safeUnlinkJobFile(jobFile(id));
    } catch {
      /* ignore */
    }
  }
}

function newState() {
  return {
    sessionId: null,
    finalText: null,
    finishReason: null,
    finishSignal: null,
    fallbackText: "",
    usage: null,
    error: null,
    steps: [],
    totalSteps: 0,
    lineBuf: "",
    droppingLine: false,
    rawLines: "",
  };
}

function pushStep(job, step) {
  job.state.totalSteps += 1;
  if (job.state.steps.length >= MAX_STEPS) return null;
  job.state.steps.push(step);
  return step;
}

function consumeEvent(job, ev) {
  if (!isPlainObject(ev) || typeof ev.type !== "string") return;
  switch (ev.type) {
    case "session":
      if (typeof ev.sessionId === "string" && ev.sessionId) job.state.sessionId = ev.sessionId;
      break;
    case "text":
      job.state.fallbackText = tail(job.state.fallbackText + String(ev.text ?? ""), MAX_TEXT);
      break;
    case "thinking":
      break;
    case "final":
      job.state.finalText = tail(String(ev.text ?? ""), MAX_TEXT);
      job.state.finishReason = ev.reason ?? null;
      if (typeof ev.sessionId === "string" && ev.sessionId) job.state.sessionId = ev.sessionId;
      break;
    case "error":
      job.state.error = { message: String(ev.message || ev.error || JSON.stringify(ev).slice(0, 500)) };
      break;
    case "status":
      if (isPlainObject(ev.usage)) job.state.usage = ev.usage;
      break;
    case "tool_call":
      pushStep(job, {
        tool: typeof ev.tool === "string" ? ev.tool : "unknown",
        call_id: ev.callId ?? null,
        status: "running",
        input: tail(JSON.stringify(ev.input ?? null), 300),
      });
      break;
    case "tool_result": {
      if (ev.callId === undefined || ev.callId === null) break;
      const step = job.state.steps.find((s) => s.call_id === ev.callId);
      if (step && step.status === "running") {
        step.status = ev.status === "error" ? "error" : "done";
        if (ev.result !== undefined && ev.result !== null) {
          const preview =
            typeof ev.result === "string" ? ev.result : JSON.stringify(ev.result);
          step.result_preview = tail(preview, 300);
        }
      }
      break;
    }
    default:
      break;
  }
}

function consumeLine(job, line) {
  if (!line) return;
  let ev;
  try {
    ev = JSON.parse(line);
  } catch {
    job.state.rawLines = tail(job.state.rawLines + line + "\n", 4000);
    return;
  }
  if (!isPlainObject(ev)) {
    job.state.rawLines = tail(job.state.rawLines + line + "\n", 4000);
    return;
  }
  consumeEvent(job, ev);
}

function consumeStdout(job, chunk) {
  let rest = chunk;
  while (rest.length > 0) {
    if (job.state.droppingLine) {
      const nl = rest.indexOf("\n");
      if (nl < 0) return;
      rest = rest.slice(nl + 1);
      job.state.droppingLine = false;
      continue;
    }
    const nl = rest.indexOf("\n");
    if (nl < 0) {
      job.state.lineBuf += rest;
      if (job.state.lineBuf.length > MAX_LINE_BUF) {
        job.state.rawLines = tail(
          job.state.rawLines + `[dropped oversized stdout event >${MAX_LINE_BUF} chars]\n`,
          4000
        );
        job.state.lineBuf = "";
        job.state.droppingLine = true;
      }
      return;
    }
    if (job.state.lineBuf.length + nl > MAX_LINE_BUF) {
      job.state.rawLines = tail(
        job.state.rawLines + `[dropped oversized stdout event >${MAX_LINE_BUF} chars]\n`,
        4000
      );
      job.state.lineBuf = "";
      rest = rest.slice(nl + 1);
      continue;
    }
    const line = (job.state.lineBuf + rest.slice(0, nl)).trim();
    job.state.lineBuf = "";
    rest = rest.slice(nl + 1);
    consumeLine(job, line);
  }
}

function flushLineBuf(job) {
  if (job.state.droppingLine) {
    job.state.droppingLine = false;
    job.state.lineBuf = "";
    return;
  }
  const rest = job.state.lineBuf.trim();
  job.state.lineBuf = "";
  if (rest) consumeLine(job, rest);
}

function clearJobTimers(job) {
  if (job.watchdog) {
    clearTimeout(job.watchdog);
    job.watchdog = null;
  }
  if (job.killTimer) {
    clearTimeout(job.killTimer);
    job.killTimer = null;
  }
}

function startJob({ prompt, cwd, session_id }) {
  if (shuttingDown) throw new Error("服务正在关闭，拒绝启动新任务");
  if (typeof prompt !== "string" || prompt.trim() === "") throw new Error("prompt 不能为空");
  if (runningCount() >= MAX_JOBS) throw new Error(`同时运行的任务已达上限 ${MAX_JOBS}，请稍后再试或先 cancel`);
  const workdir = resolveValidatedCwd(cwd);
  const cliArgs = buildArgs(session_id);

  const id = crypto.randomBytes(6).toString("hex");
  const child = spawn(DSH_BIN, cliArgs, {
    cwd: workdir,
    env: childEnv(),
    stdio: ["pipe", "pipe", "pipe"],
    detached: true, // 独立进程组，便于 cancel 时连同子进程一起回收
  });

  const job = {
    id,
    status: "running",
    cwd: workdir,
    promptPreview: head(prompt, 200),
    sessionId: typeof session_id === "string" && session_id ? session_id : null,
    startedAt: new Date().toISOString(),
    finishedAt: null,
    exitCode: null,
    stderr: "",
    state: newState(),
    child,
    watchdog: null,
    killTimer: null,
    restored: false,
  };
  if (job.sessionId) job.state.sessionId = job.sessionId;

  child.stdin.on("error", () => {});
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (d) => consumeStdout(job, d));
  child.stderr.on("data", (d) => {
    job.stderr = tail(job.stderr + d, MAX_OUTPUT);
  });
  child.on("error", (err) => {
    clearJobTimers(job);
    if (job.status === "running") job.status = "error";
    if (!job.state.error) job.state.error = { message: `子进程启动失败: ${err.code || "ERROR"}` };
    job.stderr = tail(job.stderr + "\nerror: " + err.message, MAX_OUTPUT);
    job.finishedAt = job.finishedAt || new Date().toISOString();
    job.child = null;
    persistJob(job);
    pruneJobs();
  });
  child.on("close", (code, signal) => {
    clearJobTimers(job);
    flushLineBuf(job);
    if (job.status === "running") job.status = code === 0 ? "done" : "error";
    job.exitCode = code;
    job.finishedAt = job.finishedAt || new Date().toISOString();
    job.child = null;
    if (signal) job.state.finishSignal = `signal:${signal}`;
    log(`job ${id} ${job.status} exit=${code}`);
    persistJob(job);
    pruneJobs();
  });

  try {
    child.stdin.end(prompt);
  } catch {
    // stdin 失败会通过 error/close 回调落到任务状态
  }

  // 防僵尸兜底：超过 DSH_JOB_MAX_SEC 一律连同进程组杀掉并标记 timed_out
  job.watchdog = setTimeout(() => {
    if (job.status !== "running") return;
    log(`job ${id} 运行超过上限 ${JOB_MAX_SEC}s，强制终止`);
    if (!job.state.error) {
      job.state.error = { message: `超过单任务最大运行时长 ${JOB_MAX_SEC}s，任务已被强制终止（timed_out）` };
    }
    killJob(job, "timed_out");
  }, JOB_MAX_SEC * 1000);
  job.watchdog.unref();

  jobs.set(id, job);
  persistJob(job); // 创建即落盘，服务重启后可识别残留 running
  log(`job ${id} started cwd=${workdir} resume=${job.sessionId || "-"} max=${JOB_MAX_SEC}s`);
  return job;
}

function sendGroupSignal(child, sig) {
  if (!child || child.pid === undefined) return;
  try {
    process.kill(-child.pid, sig);
  } catch {
    try {
      child.kill(sig);
    } catch {
      /* 已退出 */
    }
  }
}

function killJob(job, status = "cancelled", graceMs = KILL_GRACE_MS) {
  if (job.watchdog) {
    clearTimeout(job.watchdog);
    job.watchdog = null;
  }
  if (!job.child || job.child.pid === undefined) {
    if (job.status === "running") {
      job.status = status;
      job.finishedAt = job.finishedAt || new Date().toISOString();
      persistJob(job);
    }
    return false;
  }
  job.status = status;
  job.finishedAt = job.finishedAt || new Date().toISOString();
  const child = job.child;
  sendGroupSignal(child, "SIGTERM");
  if (job.killTimer) clearTimeout(job.killTimer);
  job.killTimer = setTimeout(() => {
    job.killTimer = null;
    if (job.child === child) sendGroupSignal(child, "SIGKILL");
  }, graceMs);
  job.killTimer.unref();
  persistJob(job);
  return true;
}

function parseRecentTools(value) {
  if (value === undefined) return DEFAULT_RECENT_TOOLS;
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0) {
    throw new Error("recent_tools 必须为非负整数");
  }
  return value;
}

function parseIncludeTools(value) {
  if (value === undefined) return false;
  if (typeof value !== "boolean") {
    throw new Error("include_tools 必须为布尔值");
  }
  return value;
}

function jobView(job, opts = {}) {
  const s = job.state;
  const recorded = s.steps.length;
  const total = Math.max(s.totalSteps, recorded);
  const includeTools = parseIncludeTools(opts.include_tools);
  const recent = parseRecentTools(opts.recent_tools);
  const shown = includeTools ? s.steps : s.steps.slice(Math.max(0, recorded - recent));
  const toolCallsNote =
    shown.length < total
      ? includeTools
        ? `仅保留前 ${recorded}/${total} 条工具调用（上限 ${MAX_STEPS} 条）。`
        : recorded < total
          ? `共 ${total} 条工具调用，已保留前 ${recorded} 条；当前返回其中最后 ${shown.length} 条。传 include_tools:true 获取全部已保留轨迹，或用 recent_tools 调整条数。`
          : `仅返回最近 ${shown.length}/${total} 条工具调用；传 include_tools:true 获取全部已保留轨迹（最多前 ${MAX_STEPS} 条），或用 recent_tools 调整条数。`
      : null;
  return {
    job_id: job.id,
    status: job.status,
    exit_code: job.exitCode,
    session_id: s.sessionId ?? job.sessionId ?? null,
    cwd: job.cwd,
    prompt_preview: job.promptPreview,
    started_at: job.startedAt,
    finished_at: job.finishedAt,
    elapsed_sec: elapsedSec(job),
    tool_calls_count: total,
    tool_calls_shown: shown.length,
    tool_calls_truncated: shown.length < total,
    tool_calls_note: toolCallsNote,
    tool_calls: shown,
    reply: s.finalText !== null ? s.finalText : s.fallbackText || null,
    finish_reason: s.finishReason,
    finish_signal: s.finishSignal,
    usage: s.usage,
    error: s.error,
    stderr_tail: tail(job.stderr, 3000),
    raw_tail: tail(s.rawLines, 1500),
  };
}

// ---------------------------------------------------------------------------
// 工具定义
// ---------------------------------------------------------------------------

const TOOLS = [
  {
    name: "dsh_status",
    title: "Check server status",
    description:
      "检查服务端健康状态：Node/dsh 版本、并发与超时配置、正在运行的后台任务。",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
  },
  {
    name: "dsh_run",
    title: "Run a dsh task (wait for result)",
    description:
      `在服务器上同步执行一次 headless dsh 任务并等待结果，默认最多等 ${DEFAULT_RUN_TIMEOUT_SEC} 秒；超时后任务仍在后台继续跑，改用 dsh_poll 取结果。更长的任务请直接用 dsh_start + dsh_poll。返回最终回答、session_id（可传回续跑同一会话）、耗时 elapsed_sec 以及最近 recent_tools 条工具调用（include_tools:true 返回全部）。`,
    inputSchema: {
      type: "object",
      properties: {
        prompt: { type: "string", description: "交给 dsh 的任务描述。" },
        cwd: { type: "string", description: "服务器上的工作目录；不传则用默认目录。" },
        session_id: { type: "string", description: "可选：续跑已有会话的 session_id（必须与首次运行同一 cwd）。" },
        timeout_sec: {
          type: "number",
          minimum: MIN_RUN_TIMEOUT_SEC,
          maximum: MAX_RUN_TIMEOUT_SEC,
          description: `等待秒数，默认 ${DEFAULT_RUN_TIMEOUT_SEC}，范围 ${MIN_RUN_TIMEOUT_SEC}-${MAX_RUN_TIMEOUT_SEC}。超时后任务仍在后台运行，用 dsh_poll 取结果。`,
        },
        include_tools: {
          type: "boolean",
          description: "可选：true 时返回全部工具调用（默认 false，只返回最近 recent_tools 条）。",
        },
        recent_tools: {
          type: "number",
          minimum: 0,
          description: `可选：返回最近多少条工具调用，默认 ${DEFAULT_RECENT_TOOLS}。`,
        },
      },
      required: ["prompt"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
  },
  {
    name: "dsh_start",
    title: "Start a long dsh task in background",
    description:
      `在后台启动一个可能长时间运行的 headless dsh 任务，立即返回 job_id。之后用 dsh_poll 轮询结果，必要时用 dsh_cancel 取消。单任务最长运行 ${JOB_MAX_SEC} 秒（约 ${Math.round((JOB_MAX_SEC / 60) * 10) / 10} 分钟），超时会被强制终止并标记 timed_out。`,
    inputSchema: {
      type: "object",
      properties: {
        prompt: { type: "string", description: "交给 dsh 的任务描述。" },
        cwd: { type: "string", description: "服务器上的工作目录；不传则用默认目录。" },
        session_id: { type: "string", description: "可选：续跑已有会话的 session_id。" },
      },
      required: ["prompt"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
  },
  {
    name: "dsh_poll",
    title: "Poll a background dsh task",
    description:
      `查看 dsh_start 或 dsh_run 启动的后台任务的状态、最终回答、耗时（elapsed_sec）与工具调用轨迹、stderr。为省 token，默认只返回最近 ${DEFAULT_RECENT_TOOLS} 条工具调用（tool_calls_count 是总数，tool_calls_truncated 表示是否被截断），需要全部就传 include_tools:true。历史任务持久化落盘，服务重启后仍可查询。`,
    inputSchema: {
      type: "object",
      properties: {
        job_id: { type: "string", description: "dsh_start 或 dsh_run 返回的 job_id。" },
        include_tools: {
          type: "boolean",
          description: "可选：true 时返回全部工具调用；默认 false，只返回最近 recent_tools 条。",
        },
        recent_tools: {
          type: "number",
          minimum: 0,
          description: `可选：返回最近多少条工具调用，默认 ${DEFAULT_RECENT_TOOLS}；0 表示不返回工具调用。`,
        },
      },
      required: ["job_id"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
  },
  {
    name: "dsh_cancel",
    title: "Cancel a background dsh task",
    description: "终止一个正在运行的后台任务（对整个进程组发 SIGTERM，5 秒后仍未退出则 SIGKILL）。",
    inputSchema: {
      type: "object",
      properties: { job_id: { type: "string", description: "要取消的 job_id。" } },
      required: ["job_id"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
  },
];

const TOOL_MAP = new Map(TOOLS.map((t) => [t.name, t]));

function validateToolArgs(tool, args) {
  if (!isPlainObject(args)) {
    throw new Error("arguments 必须为 JSON 对象");
  }
  const props = tool.inputSchema.properties || {};
  const allowed = new Set(Object.keys(props));
  for (const key of Object.keys(args)) {
    if (!allowed.has(key)) {
      throw new Error(`未知参数: ${sanitizeForLog(key, 40)}`);
    }
  }
  for (const reqKey of tool.inputSchema.required || []) {
    if (!(reqKey in args) || args[reqKey] === undefined) {
      throw new Error(`缺少必填参数: ${reqKey}`);
    }
  }
}

function getDshVersion() {
  return new Promise((resolve) => {
    execFile(DSH_BIN, ["--version"], { timeout: 5000, env: childEnv() }, (err, stdout) => {
      if (err) {
        resolve(`error: ${err.code || "FAILED"}`);
        return;
      }
      resolve(String(stdout || "").trim() || "unknown");
    });
  });
}

function textResult(payload, isError = false) {
  return {
    ...(isError ? { isError: true } : {}),
    content: [{ type: "text", text: typeof payload === "string" ? payload : JSON.stringify(payload, null, 2) }],
  };
}

async function callTool(name, args = {}) {
  const tool = TOOL_MAP.get(name);
  if (!tool) return textResult(`Unknown tool: ${sanitizeForLog(name)}`, true);
  validateToolArgs(tool, args);

  if (name === "dsh_status") {
    const dshVersion = await getDshVersion();
    const active = [...jobs.values()]
      .filter((j) => j.status === "running")
      .map((j) => ({
        job_id: j.id,
        started_at: j.startedAt,
        session_id: j.state.sessionId,
      }));
    return textResult({
      ok: true,
      uptime_sec: Math.floor(os.uptime()),
      server_time: new Date().toISOString(),
      node: process.version,
      mcp_server_version: VERSION,
      dsh_version: dshVersion,
      max_concurrent_jobs: MAX_JOBS,
      job_max_sec: JOB_MAX_SEC,
      persistence_enabled: persistOk,
      known_jobs: jobs.size,
      active_jobs: active,
      tools: TOOLS.map((t) => t.name),
    });
  }

  if (name === "dsh_start") {
    const job = startJob(args);
    return textResult({ job_id: job.id, status: job.status, cwd: job.cwd, hint: "用 dsh_poll(job_id) 取结果" });
  }

  if (name === "dsh_poll") {
    if (typeof args.job_id !== "string" || !args.job_id) {
      throw new Error("job_id 必须为非空字符串");
    }
    const job = jobs.get(args.job_id);
    if (!job) return textResult(`Job not found: ${sanitizeForLog(args.job_id, 40)}`, true);
    return textResult(jobView(job, { include_tools: args.include_tools, recent_tools: args.recent_tools }));
  }

  if (name === "dsh_cancel") {
    if (typeof args.job_id !== "string" || !args.job_id) {
      throw new Error("job_id 必须为非空字符串");
    }
    const job = jobs.get(args.job_id);
    if (!job) return textResult(`Job not found: ${sanitizeForLog(args.job_id, 40)}`, true);
    if (job.status !== "running") {
      return textResult({ job_id: job.id, status: job.status, note: "任务已经结束，无需取消" });
    }
    killJob(job, "cancelled");
    return textResult({ job_id: job.id, status: job.status });
  }

  if (name === "dsh_run") {
    if (args.timeout_sec !== undefined) {
      if (typeof args.timeout_sec !== "number" || !Number.isFinite(args.timeout_sec)) {
        throw new Error("timeout_sec 必须为有效数字");
      }
    }
    const waitSec =
      typeof args.timeout_sec === "number" ? args.timeout_sec : DEFAULT_RUN_TIMEOUT_SEC;
    // 先校验视图参数，避免启动任务后才抛错
    parseIncludeTools(args.include_tools);
    parseRecentTools(args.recent_tools);

    const job = startJob(args);
    const timeoutMs = Math.min(Math.max(waitSec * 1000, MIN_RUN_TIMEOUT_SEC * 1000), MAX_RUN_TIMEOUT_SEC * 1000);
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        clearInterval(check);
        resolve();
      };
      const timer = setTimeout(finish, timeoutMs);
      const check = setInterval(() => {
        if (job.status !== "running") finish();
      }, 200);
    });
    const view = jobView(job, { include_tools: args.include_tools, recent_tools: args.recent_tools });
    if (job.status === "running") {
      view.note = `等待 ${Math.round(timeoutMs / 1000)} 秒仍未结束，任务继续在后台运行；用 dsh_poll(job_id="${job.id}") 取结果，或 dsh_cancel 取消。`;
    }
    return textResult(view, job.status === "error" || job.status === "timed_out");
  }

  return textResult(`Unknown tool: ${sanitizeForLog(name)}`, true);
}

// ---------------------------------------------------------------------------
// HTTP / JSON-RPC
// ---------------------------------------------------------------------------

function negotiateProtocol(requested) {
  return PROTOCOL_VERSIONS.includes(requested) ? requested : PROTOCOL_VERSIONS[0];
}

async function handleRpc(rpc) {
  // 返回 null 表示通知/响应（不需要响应体）
  if (!isPlainObject(rpc)) {
    return { jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid Request" } };
  }
  const hasId = Object.prototype.hasOwnProperty.call(rpc, "id");
  if (typeof rpc.method !== "string") {
    if (hasId && (Object.prototype.hasOwnProperty.call(rpc, "result") || Object.prototype.hasOwnProperty.call(rpc, "error"))) {
      return null; // 客户端发来的 JSON-RPC 响应，忽略
    }
    return { jsonrpc: "2.0", id: hasId ? rpc.id ?? null : null, error: { code: -32600, message: "Invalid Request" } };
  }
  if (!hasId) {
    // 无 id 视为 JSON-RPC 通知
    return null;
  }

  const id = rpc.id ?? null;
  try {
    switch (rpc.method) {
      case "initialize": {
        const params = isPlainObject(rpc.params) ? rpc.params : {};
        return {
          jsonrpc: "2.0",
          id,
          result: {
            protocolVersion: negotiateProtocol(params.protocolVersion),
            capabilities: { tools: { listChanged: false } },
            serverInfo: { name: SERVER_NAME, version: VERSION },
            instructions:
              `这些工具在服务器上驱动 DeepSeek Harness (dsh) headless agent。短任务用 dsh_run（默认最多等 ${DEFAULT_RUN_TIMEOUT_SEC} 秒）并等待结果；预计超过 1 分钟的用 dsh_start + dsh_poll。dsh_poll 默认只返回最近 ${DEFAULT_RECENT_TOOLS} 条工具调用，需要完整轨迹传 include_tools:true。dsh_run/dsh_poll 返回的 session_id 可以传回 session_id 字段续跑同一会话。不要凭空编造执行结果，一切以工具返回为准。`,
          },
        };
      }
      case "ping":
        return { jsonrpc: "2.0", id, result: {} };
      case "tools/list":
        return { jsonrpc: "2.0", id, result: { tools: TOOLS } };
      case "tools/call": {
        const params = isPlainObject(rpc.params) ? rpc.params : {};
        if (!TOOL_MAP.has(params.name)) {
          return {
            jsonrpc: "2.0",
            id,
            error: { code: -32602, message: `Unknown tool: ${sanitizeForLog(params.name)}` },
          };
        }
        const toolArgs = params.arguments === undefined ? {} : params.arguments;
        try {
          const result = await callTool(params.name, toolArgs);
          return { jsonrpc: "2.0", id, result };
        } catch (err) {
          return { jsonrpc: "2.0", id, result: textResult(err.message || "Tool execution failed", true) };
        }
      }
      case "resources/list":
        return { jsonrpc: "2.0", id, result: { resources: [] } };
      case "prompts/list":
        return { jsonrpc: "2.0", id, result: { prompts: [] } };
      default:
        return {
          jsonrpc: "2.0",
          id,
          error: { code: -32601, message: `Method not found: ${sanitizeForLog(rpc.method)}` },
        };
    }
  } catch (err) {
    log("rpc error", sanitizeForLog(rpc.method), err.message);
    return { jsonrpc: "2.0", id, error: { code: -32603, message: "Internal error" } };
  }
}

function setSecurityHeaders(res) {
  res.setHeader("Cache-Control", "no-store");
  res.setHeader("X-Content-Type-Options", "nosniff");
}

function applyCorsHeaders(req, res) {
  if (!CORS_ORIGIN) return;
  const origin = req.headers.origin;
  if (CORS_ORIGIN === "*") {
    res.setHeader("Access-Control-Allow-Origin", "*");
  } else if (origin && origin === CORS_ORIGIN) {
    res.setHeader("Access-Control-Allow-Origin", CORS_ORIGIN);
    res.setHeader("Vary", "Origin");
  } else {
    return;
  }
  res.setHeader("Access-Control-Allow-Methods", "POST, DELETE, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept, Mcp-Session-Id, Mcp-Protocol-Version, Last-Event-ID");
  res.setHeader("Access-Control-Max-Age", "86400");
}

function sendJson(res, status, payload, extraHeaders = {}) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(body),
    ...extraHeaders,
  });
  res.end(body);
}

function sendText(res, status, text, extraHeaders = {}) {
  res.writeHead(status, {
    "Content-Type": "text/plain; charset=utf-8",
    "Content-Length": Buffer.byteLength(text),
    ...extraHeaders,
  });
  res.end(text);
}

async function readBody(req) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > MAX_BODY) {
      const err = new Error("payload too large");
      err.code = "TOO_LARGE";
      throw err;
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

const server = http.createServer(async (req, res) => {
  try {
    setSecurityHeaders(res);

    let url;
    try {
      url = new URL(req.url || "/", "http://127.0.0.1");
    } catch {
      return sendJson(res, 400, { error: "Invalid request URL" });
    }
    const pathname = url.pathname;

    if (pathname === "/healthz") {
      if (req.method === "GET") return sendText(res, 200, "ok");
      if (req.method === "HEAD") {
        res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
        return res.end();
      }
      return sendText(res, 405, "Method Not Allowed", { Allow: "GET, HEAD" });
    }

    // 解析两种端点：/mcp（Bearer）与 /t/<token>/mcp（路径携带）
    let pathToken = "";
    let isMcp = false;
    if (pathname === "/mcp") {
      isMcp = true;
    } else {
      const m = /^\/t\/([^/]+)\/mcp$/.exec(pathname);
      if (m) {
        isMcp = true;
        try {
          pathToken = decodeURIComponent(m[1]);
        } catch {
          pathToken = "";
        }
      }
    }
    if (!isMcp) {
      return sendText(res, 404, "Not Found");
    }

    applyCorsHeaders(req, res);

    if (req.method === "OPTIONS") {
      res.writeHead(204);
      return res.end();
    }

    // 若携带了 Authorization header，则严格按该 header 鉴权，不再回退到 pathToken
    const auth = parseAuthorization(req);
    const presented = auth.present ? auth.token : pathToken;
    if (!tokenMatches(presented)) {
      log(`401 ${req.method} ${pathname === "/mcp" ? "/mcp" : "/t/***/mcp"}`);
      return sendJson(res, 401, { error: "Unauthorized" });
    }

    if (req.method === "GET") {
      // 本服务端不提供 SSE 流
      res.writeHead(405, { Allow: "POST, DELETE, OPTIONS" });
      return res.end();
    }
    if (req.method === "DELETE") {
      return sendJson(res, 200, { ok: true });
    }
    if (req.method !== "POST") {
      res.writeHead(405, { Allow: "POST, DELETE, OPTIONS" });
      return res.end();
    }

    if (shuttingDown) {
      return sendJson(res, 503, { error: "Server is shutting down" }, { Connection: "close" });
    }

    const contentType = req.headers["content-type"];
    if (contentType !== undefined) {
      const mediaType = String(contentType).split(";", 1)[0].trim().toLowerCase();
      if (mediaType !== "application/json") {
        return sendJson(res, 415, { error: "Content-Type must be application/json" });
      }
    }

    let raw;
    try {
      raw = await readBody(req);
    } catch (err) {
      if (err.code === "TOO_LARGE") {
        sendJson(res, 413, { error: err.message }, { Connection: "close" });
        req.destroy();
        return;
      }
      return sendJson(res, 400, { error: err.message });
    }

    let rpc;
    try {
      rpc = JSON.parse(raw);
    } catch {
      return sendJson(res, 400, { jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } });
    }

    const started = Date.now();
    if (Array.isArray(rpc)) {
      if (rpc.length === 0) {
        return sendJson(res, 400, { jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid Request" } });
      }
      if (rpc.length > MAX_BATCH) {
        return sendJson(res, 400, {
          jsonrpc: "2.0",
          id: null,
          error: { code: -32600, message: `Batch size exceeds limit (${MAX_BATCH})` },
        });
      }
      const results = [];
      for (const item of rpc) {
        const out = await handleRpc(item);
        if (out !== null) results.push(out);
      }
      if (results.length === 0) {
        res.writeHead(202);
        return res.end();
      }
      log(`200 batch(${rpc.length}) ${Date.now() - started}ms`);
      return sendJson(res, 200, results);
    }

    const out = await handleRpc(rpc);
    if (out === null) {
      res.writeHead(202);
      return res.end();
    }
    const methodLabel = sanitizeForLog(rpc?.method, 40);
    const toolLabel =
      rpc?.method === "tools/call" ? ":" + sanitizeForLog(rpc?.params?.name || "?", 40) : "";
    log(`200 ${methodLabel}${toolLabel} ${Date.now() - started}ms`);
    return sendJson(res, 200, out);
  } catch (err) {
    log("unhandled", err);
    if (!res.headersSent) {
      sendJson(res, 500, { jsonrpc: "2.0", id: null, error: { code: -32603, message: "Internal error" } });
    } else if (!res.writableEnded) {
      res.end();
    }
  }
});

server.headersTimeout = 30000;
server.requestTimeout = 620000; // 大于 dsh_run 最大等待 600s
server.keepAliveTimeout = 65000;

server.on("clientError", (err, socket) => {
  try {
    socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n");
  } catch {
    /* ignore */
  }
});

function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  log(`received ${signal}, shutting down`);

  const running = [...jobs.values()].filter((j) => j.status === "running");
  const closePromises = [];
  for (const job of running) {
    const child = job.child;
    if (child) {
      closePromises.push(new Promise((resolve) => child.once("close", resolve)));
    }
    killJob(job, "cancelled", SHUTDOWN_SIGKILL_MS);
  }

  const closeServerPromise = new Promise((resolve) => server.close(resolve));
  server.closeIdleConnections?.();

  const waitAll = Promise.allSettled([closeServerPromise, ...closePromises]);
  const timer = setTimeout(() => {
    for (const job of running) {
      if (job.child) sendGroupSignal(job.child, "SIGKILL");
    }
    process.exit(0);
  }, SHUTDOWN_WAIT_MS);
  timer.unref();

  waitAll.then(() => {
    clearTimeout(timer);
    process.exit(0);
  });
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

loadPersistedJobs();

server.listen(PORT, HOST, () => {
  log(
    `${SERVER_NAME} ${VERSION} listening on http://${HOST}:${PORT}/mcp (dsh=${DSH_BIN}, cwd=${DEFAULT_CWD}, jobs=${JOBS_DIR}, job_max=${JOB_MAX_SEC}s)`
  );
});
