import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawn, spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const DEFAULT_DIST_DIR = path.resolve(SCRIPT_DIR, '../../dist');

const USAGE = `Portable Copilot Chromium E2E Harness (Batch 3 / 3.1)

Usage:
  node tests/e2e/copilot_chromium_e2e.mjs [options]

Options:
  --mode=green|red|fb301      Scenario suite to run (default: green)
  --browser-path=<path>       Chromium/Chrome executable path
  --chrome-path=<path>        Alias for --browser-path
  --dist-dir=<path>           Built frontend static directory (default: ../../dist relative to script)
  --base-url=<http://h:p>     Bind URL for the local harness HTTP/SSE server (derives host/port)
  --host=<host>               Bind host for the local harness server (default: 127.0.0.1)
  --port=<port>               Bind port for the local harness server (default: 0, ephemeral)
  --help, -h                  Show this help message and exit

Environment variables (lower precedence than CLI flags):
  E2E_MODE
  E2E_BROWSER_PATH | CHROME_PATH | CHROMIUM_PATH | PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH
  E2E_DIST_DIR
  E2E_BASE_URL
  E2E_HOST
  E2E_PORT
  PLAYWRIGHT_BROWSERS_PATH    Custom Playwright cache directory for auto-discovery
`;

function parseArgs(argv) {
  const opts = {};
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--help' || arg === '-h') {
      opts.help = true;
      continue;
    }
    const eqIdx = arg.indexOf('=');
    const key = eqIdx >= 0 ? arg.slice(0, eqIdx) : arg;
    const inlineVal = eqIdx >= 0 ? arg.slice(eqIdx + 1) : undefined;
    const takeValue = () => {
      if (inlineVal !== undefined) return inlineVal;
      const next = argv[i + 1];
      if (next === undefined || next.startsWith('--')) {
        throw new Error(`Missing value for option ${key}`);
      }
      i += 1;
      return next;
    };

    switch (key) {
      case '--mode':
        opts.mode = takeValue();
        break;
      case '--browser-path':
      case '--chrome-path':
        opts.browserPath = takeValue();
        break;
      case '--dist-dir':
        opts.distDir = takeValue();
        break;
      case '--base-url':
        opts.baseUrl = takeValue();
        break;
      case '--host':
        opts.host = takeValue();
        break;
      case '--port':
        opts.port = takeValue();
        break;
      default:
        throw new Error(`Unknown option: ${arg}`);
    }
  }
  return opts;
}

function findPlaywrightChromiumInDir(baseDir) {
  if (!baseDir || !fs.existsSync(baseDir)) return null;
  let entries;
  try {
    entries = fs.readdirSync(baseDir, { withFileTypes: true });
  } catch {
    return null;
  }
  const chromiumDirs = entries
    .filter((d) => d.isDirectory() && d.name.startsWith('chromium'))
    .map((d) => d.name)
    .sort()
    .reverse();

  const relCandidates = [
    ['chrome-win64', 'chrome.exe'],
    ['chrome-win', 'chrome.exe'],
    ['chrome-linux64', 'chrome'],
    ['chrome-linux', 'chrome'],
    ['chrome-mac-arm64', 'Google Chrome for Testing.app', 'Contents', 'MacOS', 'Google Chrome for Testing'],
    ['chrome-mac', 'Chromium.app', 'Contents', 'MacOS', 'Chromium'],
  ];

  for (const dirName of chromiumDirs) {
    for (const rel of relCandidates) {
      const candidate = path.join(baseDir, dirName, ...rel);
      if (fs.existsSync(candidate) && fs.statSync(candidate).isFile()) {
        return candidate;
      }
    }
  }
  return null;
}

function lookupExecutableOnPath(names) {
  const cmd = process.platform === 'win32' ? 'where' : 'which';
  for (const name of names) {
    const res = spawnSync(cmd, [name], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] });
    if (res.status === 0 && res.stdout) {
      const firstLine = res.stdout
        .split(/\r?\n/)
        .map((s) => s.trim())
        .find((s) => s && fs.existsSync(s));
      if (firstLine) return firstLine;
    }
  }
  return null;
}

function resolveBrowserPath(explicitPath) {
  const envCandidate =
    explicitPath ||
    process.env.E2E_BROWSER_PATH ||
    process.env.CHROME_PATH ||
    process.env.CHROMIUM_PATH ||
    process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH;

  if (envCandidate) {
    const resolved = path.resolve(envCandidate);
    if (!fs.existsSync(resolved) || !fs.statSync(resolved).isFile()) {
      throw new Error(`Configured browser executable does not exist: ${resolved}`);
    }
    return resolved;
  }

  const playwrightRoots = [];
  if (process.env.PLAYWRIGHT_BROWSERS_PATH && process.env.PLAYWRIGHT_BROWSERS_PATH !== '0') {
    playwrightRoots.push(process.env.PLAYWRIGHT_BROWSERS_PATH);
  }
  if (process.platform === 'win32') {
    if (process.env.LOCALAPPDATA) {
      playwrightRoots.push(path.join(process.env.LOCALAPPDATA, 'ms-playwright'));
    }
  } else if (process.platform === 'darwin') {
    playwrightRoots.push(path.join(os.homedir(), 'Library', 'Caches', 'ms-playwright'));
  } else {
    playwrightRoots.push(path.join(os.homedir(), '.cache', 'ms-playwright'));
  }

  for (const root of playwrightRoots) {
    const found = findPlaywrightChromiumInDir(root);
    if (found) return found;
  }

  const systemCandidates =
    process.platform === 'win32'
      ? [
          process.env.PROGRAMFILES && path.join(process.env.PROGRAMFILES, 'Google', 'Chrome', 'Application', 'chrome.exe'),
          process.env['PROGRAMFILES(X86)'] && path.join(process.env['PROGRAMFILES(X86)'], 'Google', 'Chrome', 'Application', 'chrome.exe'),
          process.env.LOCALAPPDATA && path.join(process.env.LOCALAPPDATA, 'Google', 'Chrome', 'Application', 'chrome.exe'),
          process.env.PROGRAMFILES && path.join(process.env.PROGRAMFILES, 'Microsoft', 'Edge', 'Application', 'msedge.exe'),
        ]
      : process.platform === 'darwin'
        ? [
            '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
            '/Applications/Chromium.app/Contents/MacOS/Chromium',
          ]
        : [
            '/usr/bin/google-chrome',
            '/usr/bin/chromium',
            '/usr/bin/chromium-browser',
          ];

  for (const candidate of systemCandidates) {
    if (candidate && fs.existsSync(candidate) && fs.statSync(candidate).isFile()) {
      return candidate;
    }
  }

  const onPath = lookupExecutableOnPath(
    process.platform === 'win32'
      ? ['chrome.exe', 'chromium.exe', 'msedge.exe']
      : ['google-chrome', 'chromium', 'chromium-browser']
  );
  if (onPath) return onPath;

  throw new Error(
    'No Chromium/Chrome executable found. Pass --browser-path=<path> or set E2E_BROWSER_PATH / CHROME_PATH.'
  );
}

function resolveDistDir(explicitDir) {
  const raw = explicitDir || process.env.E2E_DIST_DIR || DEFAULT_DIST_DIR;
  const resolved = path.resolve(raw);
  const indexHtml = path.join(resolved, 'index.html');
  if (!fs.existsSync(indexHtml) || !fs.statSync(indexHtml).isFile()) {
    throw new Error(
      `Frontend dist directory missing index.html: ${resolved}. Run "npm run build" first or pass --dist-dir=<path>.`
    );
  }
  return resolved;
}

function resolveServerBind(cliOpts) {
  const rawBaseUrl = cliOpts.baseUrl || process.env.E2E_BASE_URL || '';
  let host = cliOpts.host || process.env.E2E_HOST || '';
  let rawPort = cliOpts.port ?? process.env.E2E_PORT;

  if (rawBaseUrl) {
    let parsed;
    try {
      parsed = new URL(rawBaseUrl);
    } catch {
      throw new Error(`Invalid --base-url / E2E_BASE_URL: ${rawBaseUrl}`);
    }
    if (parsed.protocol !== 'http:') {
      throw new Error(`Harness server only supports http:// base URLs, got: ${rawBaseUrl}`);
    }
    if (!host) host = parsed.hostname;
    if (rawPort === undefined || rawPort === '') {
      rawPort = parsed.port || '80';
    }
  }

  if (!host) host = '127.0.0.1';
  const port = rawPort === undefined || rawPort === '' ? 0 : Number(rawPort);
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new Error(`Invalid --port / E2E_PORT: ${String(rawPort)} (expected integer 0..65535)`);
  }
  return { host, port };
}

function resolveMode(rawMode) {
  const candidate = (rawMode || process.env.E2E_MODE || 'green').trim().toLowerCase();
  if (candidate !== 'green' && candidate !== 'red' && candidate !== 'fb301') {
    throw new Error(`Invalid --mode: ${candidate} (expected green, red, or fb301)`);
  }
  return candidate;
}

const cliOpts = parseArgs(process.argv.slice(2));
if (cliOpts.help) {
  process.stdout.write(USAGE);
  process.exit(0);
}

const MODE = resolveMode(cliOpts.mode);
const BIND = resolveServerBind(cliOpts);
let CHROME_PATH = '';
let DIST_DIR = '';

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.woff2': 'font/woff2',
  '.woff': 'font/woff',
  '.ttf': 'font/ttf',
  '.json': 'application/json; charset=utf-8',
};

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, label, timeoutMs = 8000, intervalMs = 50) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = null;
  while (Date.now() < deadline) {
    try {
      const val = await fn();
      if (val) return val;
    } catch (e) {
      lastErr = e;
    }
    await sleep(intervalMs);
  }
  throw new Error(`Timed out waiting for ${label}${lastErr ? `: ${lastErr.message}` : ''}`);
}

class CDPClient {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener('open', resolve, { once: true });
      this.ws.addEventListener('error', (e) => reject(new Error(e.message || 'WS error')), {
        once: true,
      });
    });
    this.ws.addEventListener('message', (ev) => {
      const msg = JSON.parse(String(ev.data));
      if (msg.method === 'Runtime.exceptionThrown') {
        const desc = msg.params?.exceptionDetails?.exception?.description || msg.params?.exceptionDetails?.text;
        console.log('PAGE_EXC:', desc);
      }
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) {
          reject(new Error(`CDP ${msg.error.code}: ${msg.error.message}`));
        } else {
          resolve(msg.result);
        }
      }
    });
  }

  async send(method, params = {}) {
    await this.ready;
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }

  async eval(expression) {
    const res = await this.send('Runtime.evaluate', {
      expression,
      returnByValue: true,
      awaitPromise: true,
    });
    if (res.exceptionDetails) {
      const text = res.exceptionDetails.exception?.description || res.exceptionDetails.text;
      throw new Error(`Eval error: ${text}`);
    }
    return res.result?.value;
  }

  close() {
    try {
      this.ws.close();
    } catch {
      // ignore
    }
  }
}

async function launchChrome() {
  const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aiops-b3-cdp-'));
  const proc = spawn(
    CHROME_PATH,
    [
      '--headless=new',
      '--disable-gpu',
      '--no-sandbox',
      '--no-first-run',
      '--no-default-browser-check',
      '--disable-extensions',
      '--remote-debugging-port=0',
      `--user-data-dir=${userDataDir}`,
      'about:blank',
    ],
    { stdio: ['ignore', 'pipe', 'pipe'] }
  );

  const wsEndpoint = await new Promise((resolve, reject) => {
    let stderrBuf = '';
    const timer = setTimeout(() => reject(new Error(`Chrome startup timeout: ${stderrBuf}`)), 15000);
    proc.stderr.on('data', (chunk) => {
      const s = chunk.toString('utf8');
      stderrBuf += s;
      const m = stderrBuf.match(/DevTools listening on (ws:\/\/[^\s]+)/);
      if (m) {
        clearTimeout(timer);
        resolve(m[1]);
      }
    });
    proc.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`Chrome exited early (${code}): ${stderrBuf}`));
    });
  });

  const debugPort = new URL(wsEndpoint).port;
  const httpBase = `http://127.0.0.1:${debugPort}`;

  async function openTab(url) {
    const res = await fetch(`${httpBase}/json/new?${encodeURIComponent(url)}`, { method: 'PUT' });
    const target = await res.json();
    const client = new CDPClient(target.webSocketDebuggerUrl);
    await client.send('Page.enable');
    await client.send('Runtime.enable');
    // Wait for initial document load so origin is active before callers touch storage
    await waitFor(
      () => client.eval(`document.readyState === 'complete' && window.location.origin.startsWith('http')`),
      'tab initial load',
      8000
    );
    return { target, client };
  }

  async function closeTab(tab) {
    tab.client.close();
    await fetch(`${httpBase}/json/close/${tab.target.id}`).catch(() => {});
  }

  async function cleanup() {
    try {
      proc.kill();
    } catch {
      // ignore
    }
    await sleep(300);
    try {
      fs.rmSync(userDataDir, { recursive: true, force: true });
    } catch {
      // ignore
    }
  }

  return { openTab, closeTab, cleanup };
}

function makeIncident(id, status = 'DIAGNOSING', version = 1) {
  return {
    id,
    title: `[P1] Test Incident ${id}`,
    severity: 'P1',
    service_name: 'order-ledger',
    fault_type: 'slow_sql_lock_contention',
    status,
    alert_payload: { source: 'copilot_readonly', service_name: 'order-ledger' },
    blackboard: { stage: status, evidence: {} },
    root_cause_summary: null,
    version,
    dedup_count: 1,
    last_triggered_at: '2026-12-25T08:00:00Z',
    created_at: '2026-12-25T08:00:00Z',
    updated_at: '2026-12-25T08:00:00Z',
    resolved_at: null,
    tasks: [],
    approvals: [],
  };
}

function makeConvSummary(id, activeIncidentId = null, title = `Conv ${id}`, status = 'ACTIVE') {
  return {
    id,
    owner_actor_id: 'sre-lead-01',
    owner_role: 'SRE_APPROVER',
    title,
    status,
    active_incident_id: activeIncidentId,
    created_at: '2026-12-25T08:00:00Z',
    updated_at: '2026-12-25T08:00:00Z',
  };
}

function makeConvDetail(
  id,
  {
    activeIncidentId = null,
    convVersion = 1,
    incident = null,
    messages = [],
    title = `Conv ${id}`,
    status = activeIncidentId ? 'DIAGNOSING' : 'ACTIVE',
  } = {}
) {
  const latestMsgId = messages.reduce((m, x) => Math.max(m, x.id || 0), 0);
  return {
    ...makeConvSummary(id, activeIncidentId, title, status),
    pending_context: {},
    messages,
    incident,
    conversation_version: convVersion,
    latest_message_id: latestMsgId,
    latest_trace_id: 0,
  };
}

function formatOriginHost(host) {
  return host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
}

function createHarnessServer(apiHandler) {
  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, `http://${formatOriginHost(BIND.host)}`);
    if (url.pathname.startsWith('/api/')) {
      let rawBody = '';
      for await (const chunk of req) rawBody += chunk.toString('utf8');
      let jsonBody = null;
      if (rawBody) {
        try {
          jsonBody = JSON.parse(rawBody);
        } catch {
          jsonBody = null;
        }
      }
      if (url.pathname === '/api/v1/incidents/paged' || url.pathname === '/api/v1/traces/paged') {
        writeJson(res, 200, { items: [], total: 0, page: 1, page_size: 8, total_pages: 0 });
        return;
      }
      await apiHandler(req, res, url, jsonBody);
      return;
    }

    // Serve static SPA from configured DIST_DIR with path-traversal containment
    let relPath = decodeURIComponent(url.pathname);
    if (relPath === '/' || !path.extname(relPath)) {
      relPath = '/index.html';
    }
    const resolvedPath = path.resolve(DIST_DIR, `.${path.sep}${relPath}`);
    const isContained =
      resolvedPath === DIST_DIR || resolvedPath.startsWith(DIST_DIR + path.sep);
    if (!isContained) {
      res.writeHead(403);
      res.end('Forbidden');
      return;
    }
    if (fs.existsSync(resolvedPath) && fs.statSync(resolvedPath).isFile()) {
      const ext = path.extname(resolvedPath);
      res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream' });
      fs.createReadStream(resolvedPath).pipe(res);
    } else {
      res.writeHead(404);
      res.end('Not Found');
    }
  });

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(BIND.port, BIND.host, () => {
      const addr = server.address();
      resolve({
        server,
        origin: `http://${formatOriginHost(BIND.host)}:${addr.port}`,
        close: () =>
          new Promise((r) => {
            try {
              server.closeAllConnections?.();
            } catch {
              // ignore
            }
            const t = setTimeout(r, 1500);
            server.close(() => {
              clearTimeout(t);
              r();
            });
          }),
      });
    });
  });
}

function writeJson(res, statusCode, body) {
  res.writeHead(statusCode, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(body));
}

function defaultCapabilities() {
  return {
    mode: 'mock',
    authorized_services: ['order-ledger', 'catalog-gateway'],
    read_only_tools: ['query_slow_sql_logs', 'inspect_pg_locks'],
    runbooks: [],
    safety_policy: {
      direct_high_risk_write_allowed: false,
      approval_required_for_remediation: true,
      enable_live_remediation: false,
      enable_fault_injection: false,
    },
  };
}

async function setInputValue(client, selector, value) {
  return client.eval(`(() => {
    const el = document.querySelector(${JSON.stringify(selector)});
    if (!el) return false;
    const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
    setter.call(el, ${JSON.stringify(value)});
    el.dispatchEvent(new Event('input', { bubbles: true }));
    el.dispatchEvent(new Event('change', { bubbles: true }));
    return true;
  })()`);
}

async function clickSelector(client, selector) {
  return client.eval(`(() => {
    const el = document.querySelector(${JSON.stringify(selector)});
    if (!el || el.disabled) return false;
    el.click();
    return true;
  })()`);
}

async function waitForSelector(client, selector, timeoutMs = 8000) {
  return waitFor(
    () => client.eval(`Boolean(document.querySelector(${JSON.stringify(selector)}))`),
    `selector ${selector}`,
    timeoutMs
  );
}

// =====================================================================
// Scenario 1 (A-01-BROWSER-1): Real 2-tab localStorage non-erasure & reload
// =====================================================================
async function runA01Browser1(chrome) {
  const bAttempts = [];
  const aAttempts = [];
  let releaseTabA = null;
  const convA = makeConvSummary('conv-A', null, 'Tab A Conv');
  const convB = makeConvSummary('conv-B', null, 'Tab B Conv');

  const srv = await createHarnessServer(async (req, res, url, body) => {
    if (url.pathname === '/api/v1/health') return writeJson(res, 200, { status: 'ok', database: 'ok', redis: 'ok' });
    if (url.pathname === '/api/v1/auth/me') return writeJson(res, 200, { actor_id: 'sre-lead-01', role: 'SRE_APPROVER' });
    if (url.pathname === '/api/v1/copilot/capabilities') return writeJson(res, 200, defaultCapabilities());
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'GET') {
      return writeJson(res, 200, [convA, convB]);
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-A' && req.method === 'GET') {
      return writeJson(res, 200, makeConvDetail('conv-A', { title: 'Tab A Conv' }));
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-B' && req.method === 'GET') {
      return writeJson(res, 200, makeConvDetail('conv-B', { title: 'Tab B Conv' }));
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-B/messages' && req.method === 'POST') {
      const opId = req.headers['idempotency-key'] || body?.operation_id || '';
      bAttempts.push({ opId, content: body?.content });
      if (bAttempts.length === 1) {
        return writeJson(res, 503, { detail: 'HTTP 503: Simulated gateway timeout' });
      }
      return writeJson(res, 200, {
        conversation: convB,
        user_message: { id: 2, conversation_id: 'conv-B', role: 'user', message_type: 'query', content: body?.content, metadata_json: {}, created_at: '2026-12-25T08:00:02Z' },
        assistant_message: { id: 3, conversation_id: 'conv-B', role: 'assistant', message_type: 'plan', content: 'ok', metadata_json: {}, created_at: '2026-12-25T08:00:02Z' },
        incident: null,
        operation_id: opId,
        operation_status: 'COMPLETED',
        idempotent_replay: true,
      });
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-A/messages' && req.method === 'POST') {
      const opId = req.headers['idempotency-key'] || body?.operation_id || '';
      aAttempts.push({ opId, content: body?.content });
      // Hold Tab A in-flight while Tab B starts its pending op (reproduces real stale-map overwrite race!)
      await new Promise((r) => {
        releaseTabA = r;
      });
      return writeJson(res, 200, {
        conversation: convA,
        user_message: { id: 1, conversation_id: 'conv-A', role: 'user', message_type: 'query', content: body?.content, metadata_json: {}, created_at: '2026-12-25T08:00:01Z' },
        assistant_message: { id: 2, conversation_id: 'conv-A', role: 'assistant', message_type: 'plan', content: 'ok', metadata_json: {}, created_at: '2026-12-25T08:00:01Z' },
        incident: null,
        operation_id: opId,
        operation_status: 'COMPLETED',
        idempotent_replay: false,
      });
    }
    return writeJson(res, 200, []);
  });

  const tabA = await chrome.openTab(`${srv.origin}/copilot?conversation=conv-A`);
  const tabB = await chrome.openTab(`${srv.origin}/copilot?conversation=conv-B`);
  try {
    await tabA.client.eval(`window.localStorage.clear(); window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    await tabB.client.eval(`window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    await tabA.client.send('Page.navigate', { url: `${srv.origin}/copilot?conversation=conv-A` });
    await tabB.client.send('Page.navigate', { url: `${srv.origin}/copilot?conversation=conv-B` });

    await waitForSelector(tabA.client, '[data-testid="copilot-input"]').catch(async (e) => {
      const txt = await tabA.client.eval('document.body?.innerHTML?.slice(0,500) || ""').catch(() => '');
      throw new Error(`${e.message} | URL=${await tabA.client.eval('location.href').catch(() => '')} | HTML=${txt}`);
    });
    await waitForSelector(tabB.client, '[data-testid="copilot-input"]');
    // Ensure /auth/me finished and activeConvId settled
    await waitFor(() => tabA.client.eval(`document.body.innerText.includes('sre-lead-01')`), 'tabA auth');
    await waitFor(() => tabB.client.eval(`document.body.innerText.includes('sre-lead-01')`), 'tabB auth');
    await waitFor(() => tabA.client.eval(`document.body.innerText.includes('Tab A Conv')`), 'tabA conv');
    await waitFor(() => tabB.client.eval(`document.body.innerText.includes('Tab B Conv')`), 'tabB conv');

    // 1. Tab A starts its request and stays in-flight (Tab A's memory lacks Tab B's pending op)
    await setInputValue(tabA.client, '[data-testid="copilot-input"]', '排查 catalog-gateway 缓存异常');
    await clickSelector(tabA.client, '[data-testid="copilot-send-btn"]');
    await waitFor(() => aAttempts.length === 1 && releaseTabA !== null, 'tabA POST in-flight');

    // 2. While Tab A is in-flight, Tab B sends -> server responds 503 (pending opB_1 saved)
    await setInputValue(tabB.client, '[data-testid="copilot-input"]', '排查 order-ledger 锁等待');
    await clickSelector(tabB.client, '[data-testid="copilot-send-btn"]');
    await waitFor(() => bAttempts.length === 1, 'tabB first POST');
    await waitFor(() => tabB.client.eval(`document.body.innerText.includes('503')`), 'tabB 503 banner');

    // 3. Now Tab A finishes 200 and calls end({ retainForRetry: false })
    releaseTabA();
    await waitFor(() => tabA.client.eval(`document.querySelector('[data-testid="copilot-input"]').value === ''`), 'tabA cleared');

    // Inspect localStorage for ZERO tokens, ZERO raw message text, ZERO raw actor_id
    const lsDump = await tabB.client.eval(`JSON.stringify(Object.entries(window.localStorage))`);
    assert.equal(lsDump.includes('Bearer'), false, 'localStorage leaked Bearer token');
    assert.equal(lsDump.includes('锁等待'), false, 'localStorage leaked raw message text (锁等待)');
    assert.equal(lsDump.includes('缓存异常'), false, 'localStorage leaked raw message text (缓存异常)');
    assert.equal(lsDump.includes('sre-lead-01'), false, 'localStorage leaked raw actor_id');

    // 4. Reload Tab B and retry same message
    await tabB.client.send('Page.reload');
    await waitForSelector(tabB.client, '[data-testid="copilot-input"]');
    await waitFor(() => tabB.client.eval(`document.body.innerText.includes('sre-lead-01')`), 'tabB reload auth');
    await waitFor(() => tabB.client.eval(`document.body.innerText.includes('Tab B Conv')`), 'tabB reload conv');
    await setInputValue(tabB.client, '[data-testid="copilot-input"]', '排查 order-ledger 锁等待');
    await clickSelector(tabB.client, '[data-testid="copilot-send-btn"]');
    await waitFor(() => bAttempts.length === 2, 'tabB retry POST');

    assert.ok(bAttempts[0].opId, 'Tab B attempt 1 missing operation_id');
    assert.equal(
      bAttempts[1].opId,
      bAttempts[0].opId,
      `Tab A completing erased Tab B retry opId: attempt1=${bAttempts[0].opId}, attempt2=${bAttempts[1].opId}`
    );
  } finally {
    await chrome.closeTab(tabA);
    await chrome.closeTab(tabB);
    await srv.close();
  }
}

// =====================================================================
// Scenario 2 (A-01-BROWSER-2): Explicit "New Conversation" Idempotency Key
// =====================================================================
async function runA01Browser2(chrome) {
  const createAttempts = [];
  const createdByKey = new Map();
  let nextSeq = 1;

  const srv = await createHarnessServer(async (req, res, url, body) => {
    if (url.pathname === '/api/v1/health') return writeJson(res, 200, { status: 'ok', database: 'ok', redis: 'ok' });
    if (url.pathname === '/api/v1/auth/me') return writeJson(res, 200, { actor_id: 'sre-lead-01', role: 'SRE_APPROVER' });
    if (url.pathname === '/api/v1/copilot/capabilities') return writeJson(res, 200, defaultCapabilities());
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'GET') {
      return writeJson(res, 200, Array.from(createdByKey.values()));
    }
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'POST') {
      const headerKey = String(req.headers['idempotency-key'] || '');
      const bodyKey = String(body?.idempotency_key || '');
      createAttempts.push({ headerKey, bodyKey });
      let conv;
      if (headerKey && createdByKey.has(headerKey)) {
        conv = createdByKey.get(headerKey);
      } else {
        const cid = `conv-exp-${nextSeq++}`;
        conv = makeConvSummary(cid, null, `Explicit ${cid}`);
        createdByKey.set(headerKey || `__no_key_${nextSeq}`, conv);
      }
      if (createAttempts.length === 1) {
        return writeJson(res, 503, { detail: 'HTTP 503: Lost receipt after server commit' });
      }
      return writeJson(res, 201, conv);
    }
    const m = url.pathname.match(/^\/api\/v1\/copilot\/conversations\/([^/]+)$/);
    if (m && req.method === 'GET') {
      return writeJson(res, 200, makeConvDetail(m[1], { title: `Explicit ${m[1]}` }));
    }
    return writeJson(res, 200, []);
  });

  const tab = await chrome.openTab(`${srv.origin}/copilot`);
  try {
    await tab.client.eval(`window.localStorage.clear(); window.sessionStorage.clear(); window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    await tab.client.send('Page.navigate', { url: `${srv.origin}/copilot` });
    await waitForSelector(tab.client, '[data-testid="copilot-new-conversation-btn"]');
    await waitFor(() => tab.client.eval(`document.body.innerText.includes('sre-lead-01')`), 'auth');

    // Attempt 1 (commits server-side, returns 503)
    await clickSelector(tab.client, '[data-testid="copilot-new-conversation-btn"]');
    await waitFor(() => createAttempts.length === 1, 'create attempt 1');
    await waitFor(() => tab.client.eval(`document.body.innerText.includes('503')`), '503 error');

    // Attempt 2 (retry -> returns 201)
    await clickSelector(tab.client, '[data-testid="copilot-new-conversation-btn"]');
    await waitFor(() => createAttempts.length === 2, 'create attempt 2');
    await waitFor(() => tab.client.eval(`window.location.search.includes('conv-exp-')`), 'conv-exp selected');
    await waitFor(() => tab.client.eval(`document.body.innerText.includes('Explicit conv-exp-')`), 'create2 settled');
    await sleep(150);

    // Attempt 3 (brand-new explicit conversation -> fresh key)
    await clickSelector(tab.client, '[data-testid="copilot-new-conversation-btn"]');
    await waitFor(() => createAttempts.length === 3, 'create attempt 3');

    assert.ok(createAttempts[0].headerKey, 'Attempt 1 missing Idempotency-Key header');
    assert.equal(createAttempts[0].headerKey, createAttempts[0].bodyKey, 'Attempt 1 header/body key mismatch');
    assert.equal(createAttempts[1].headerKey, createAttempts[0].headerKey, 'Retry attempt 2 did not reuse Idempotency-Key');
    assert.notEqual(createAttempts[2].headerKey, createAttempts[1].headerKey, 'Attempt 3 must generate a fresh Idempotency-Key');
    assert.equal(createdByKey.size, 2, `Expected 2 unique conversations total (1+1), got ${createdByKey.size}`);
  } finally {
    await chrome.closeTab(tab);
    await srv.close();
  }
}

// =====================================================================
// Scenario 3 (A-02-BROWSER-1): Same-Conv Incident Switch IA(900) -> IB(9)
// =====================================================================
async function runA02Browser1(chrome) {
  const incBRequests = [];
  let incBDelivered9 = 0;
  const convSummary = makeConvSummary('conv-switch', 'inc-A', 'Switch Conv', 'DIAGNOSING');
  let synced = false;

  const srv = await createHarnessServer(async (req, res, url) => {
    if (url.pathname === '/api/v1/health') return writeJson(res, 200, { status: 'ok', database: 'ok', redis: 'ok' });
    if (url.pathname === '/api/v1/auth/me') return writeJson(res, 200, { actor_id: 'sre-lead-01', role: 'SRE_APPROVER' });
    if (url.pathname === '/api/v1/copilot/capabilities') return writeJson(res, 200, defaultCapabilities());
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'GET') {
      return writeJson(res, 200, [convSummary]);
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-switch' && req.method === 'GET') {
      const incId = synced ? 'inc-B' : 'inc-A';
      return writeJson(res, 200, makeConvDetail('conv-switch', {
        activeIncidentId: incId,
        convVersion: synced ? 2 : 1,
        incident: makeIncident(incId, 'DIAGNOSING', 1),
        title: 'Switch Conv',
      }));
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-switch/sync' && req.method === 'POST') {
      synced = true;
      return writeJson(res, 200, makeConvDetail('conv-switch', {
        activeIncidentId: 'inc-B',
        convVersion: 2,
        incident: makeIncident('inc-B', 'DIAGNOSING', 1),
        title: 'Switch Conv',
      }));
    }
    if (url.pathname === '/api/v1/incidents/inc-A/traces') {
      return writeJson(res, 200, []);
    }
    if (url.pathname === '/api/v1/incidents/inc-A/events') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });
      const ev = {
        id: 900,
        incident_id: 'inc-A',
        agent_role: 'DB_AGENT',
        event_type: 'TOOL_RESULT',
        risk_tier: 'NONE',
        summary: 'IA_TRACE_900',
        payload: {},
        created_at: '2026-12-25T08:00:01Z',
      };
      res.write(`id: 900\nevent: trace\ndata: ${JSON.stringify(ev)}\n\n`);
      req.on('close', () => {});
      return;
    }
    if (url.pathname === '/api/v1/incidents/inc-B/traces') {
      const afterId = Number(url.searchParams.get('after_id') || '0');
      incBRequests.push({ path: url.pathname + url.search, afterId, lastEventId: req.headers['last-event-id'] || '' });
      const ev = {
        id: 9,
        incident_id: 'inc-B',
        agent_role: 'DB_AGENT',
        event_type: 'TOOL_RESULT',
        risk_tier: 'NONE',
        summary: 'IB_TRACE_9',
        payload: {},
        created_at: '2026-12-25T08:00:05Z',
      };
      if (ev.id > afterId) {
        incBDelivered9 += 1;
        return writeJson(res, 200, [ev]);
      }
      return writeJson(res, 200, []);
    }
    if (url.pathname === '/api/v1/incidents/inc-B/events') {
      const afterId = Number(url.searchParams.get('after_id') || '0');
      const lastEventId = String(req.headers['last-event-id'] || '');
      incBRequests.push({ path: url.pathname + url.search, afterId, lastEventId });
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });
      const ev = {
        id: 9,
        incident_id: 'inc-B',
        agent_role: 'DB_AGENT',
        event_type: 'TOOL_RESULT',
        risk_tier: 'NONE',
        summary: 'IB_TRACE_9',
        payload: {},
        created_at: '2026-12-25T08:00:05Z',
      };
      const effectiveCursor = Math.max(afterId, Number(lastEventId || '0'));
      if (ev.id > effectiveCursor) {
        incBDelivered9 += 1;
        res.write(`id: 9\nevent: trace\ndata: ${JSON.stringify(ev)}\n\n`);
      }
      res.write(`event: complete\ndata: {}\n\n`);
      res.end();
      return;
    }
    return writeJson(res, 200, []);
  });

  const tab = await chrome.openTab(`${srv.origin}/copilot?conversation=conv-switch`);
  try {
    await tab.client.eval(`window.localStorage.clear(); window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    await tab.client.send('Page.navigate', { url: `${srv.origin}/copilot?conversation=conv-switch` });
    await waitFor(() => incBRequests.length > 0 && incBDelivered9 > 0, 'inc-B cursor=0 delivery', 8000);
    await waitFor(
      () => tab.client.eval(`document.body.innerText.includes('inc-B') && !document.body.innerText.includes('等待 Worker 认领执行')`),
      'inc-B active and toolTraces populated',
      8000
    );

    const poisoned = incBRequests.filter(
      (r) => r.path.includes('after_id=900') || r.lastEventId === '900'
    );
    assert.equal(
      poisoned.length,
      0,
      `Foreign cursor 900 leaked to inc-B: ${JSON.stringify(incBRequests)}`
    );
    assert.equal(
      incBRequests.every((r) => r.afterId === 0 && r.lastEventId === ''),
      true,
      `Expected all inc-B requests to start at cursor 0, got ${JSON.stringify(incBRequests)}`
    );
    assert.ok(incBDelivered9 >= 1, 'IB trace id=9 was never delivered over wire');
  } finally {
    await chrome.closeTab(tab);
    await srv.close();
  }
}

// =====================================================================
// Scenario 4 (A-01-BROWSER-3): Cross-actor isolation in shared localStorage
// =====================================================================
async function runA01Browser3(chrome) {
  const actor1Ops = [];
  const actor2Ops = [];
  let currentActor = { actor_id: 'alice-sre', role: 'SRE_APPROVER' };
  const convShared = makeConvSummary('conv-shared', null, 'Shared Conv');

  const srv = await createHarnessServer(async (req, res, url, body) => {
    if (url.pathname === '/api/v1/health') return writeJson(res, 200, { status: 'ok', database: 'ok', redis: 'ok' });
    if (url.pathname === '/api/v1/auth/me') return writeJson(res, 200, currentActor);
    if (url.pathname === '/api/v1/copilot/capabilities') return writeJson(res, 200, defaultCapabilities());
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'GET') return writeJson(res, 200, [convShared]);
    if (url.pathname === '/api/v1/copilot/conversations/conv-shared' && req.method === 'GET') {
      return writeJson(res, 200, makeConvDetail('conv-shared', { title: 'Shared Conv' }));
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-shared/messages' && req.method === 'POST') {
      const opId = req.headers['idempotency-key'] || body?.operation_id || '';
      if (currentActor.actor_id === 'alice-sre') {
        actor1Ops.push(opId);
        return writeJson(res, 503, { detail: 'HTTP 503: alice timeout' });
      }
      actor2Ops.push(opId);
      return writeJson(res, 200, {
        conversation: convShared,
        user_message: { id: 1, conversation_id: 'conv-shared', role: 'user', message_type: 'query', content: body?.content, metadata_json: {}, created_at: '2026-12-25T08:00:01Z' },
        assistant_message: { id: 2, conversation_id: 'conv-shared', role: 'assistant', message_type: 'plan', content: 'ok', metadata_json: {}, created_at: '2026-12-25T08:00:01Z' },
        incident: null,
        operation_id: opId,
        operation_status: 'COMPLETED',
        idempotent_replay: false,
      });
    }
    return writeJson(res, 200, []);
  });

  const tab = await chrome.openTab(`${srv.origin}/copilot?conversation=conv-shared`);
  try {
    await tab.client.eval(`window.localStorage.clear(); window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    await tab.client.send('Page.navigate', { url: `${srv.origin}/copilot?conversation=conv-shared` });
    await waitForSelector(tab.client, '[data-testid="copilot-input"]');
    await waitFor(() => tab.client.eval(`document.body.innerText.includes('alice-sre')`), 'alice auth');

    await setInputValue(tab.client, '[data-testid="copilot-input"]', '排查 order-ledger 锁等待');
    await clickSelector(tab.client, '[data-testid="copilot-send-btn"]');
    await waitFor(() => actor1Ops.length === 1, 'alice op');
    await waitFor(() => tab.client.eval(`document.body.innerText.includes('503')`), 'alice 503');

    // Switch identity to bob-sre in same browser origin & reload
    currentActor = { actor_id: 'bob-sre', role: 'SRE_APPROVER' };
    await tab.client.send('Page.reload');
    await waitForSelector(tab.client, '[data-testid="copilot-input"]');
    await waitFor(() => tab.client.eval(`document.body.innerText.includes('bob-sre')`), 'bob auth');

    await setInputValue(tab.client, '[data-testid="copilot-input"]', '排查 order-ledger 锁等待');
    await clickSelector(tab.client, '[data-testid="copilot-send-btn"]');
    await waitFor(() => actor2Ops.length === 1, 'bob op');

    assert.notEqual(actor2Ops[0], actor1Ops[0], 'bob-sre reused alice-sre pending operation_id!');
    // Switch back to alice-sre: alice's own pending op must still be intact!
    currentActor = { actor_id: 'alice-sre', role: 'SRE_APPROVER' };
    await tab.client.send('Page.reload');
    await waitForSelector(tab.client, '[data-testid="copilot-input"]');
    await waitFor(() => tab.client.eval(`document.body.innerText.includes('alice-sre')`), 'alice reload auth');
    await setInputValue(tab.client, '[data-testid="copilot-input"]', '排查 order-ledger 锁等待');
    await clickSelector(tab.client, '[data-testid="copilot-send-btn"]');
    await waitFor(() => actor1Ops.length === 2, 'alice retry op');
    assert.equal(actor1Ops[1], actor1Ops[0], 'bob completing erased alice pending operation_id!');
  } finally {
    await chrome.closeTab(tab);
    await srv.close();
  }
}

// =====================================================================
// Scenario 5 (A-02-BROWSER-2): IA(900) -> IB(9) -> IA keeps independent cursors & drops late IA backfill
// =====================================================================
async function runA02Browser2(chrome) {
  const incAReconnects = [];
  const incBRequests = [];
  let syncStage = 0; // 0 -> inc-A, 1 -> inc-B, 2 -> inc-A
  let releaseLateIncABackfill = null;
  let incATraceCallCount = 0;

  const convSummary = makeConvSummary('conv-aba', 'inc-A', 'ABA Conv', 'DIAGNOSING');
  const srv = await createHarnessServer(async (req, res, url) => {
    if (url.pathname === '/api/v1/health') return writeJson(res, 200, { status: 'ok', database: 'ok', redis: 'ok' });
    if (url.pathname === '/api/v1/auth/me') return writeJson(res, 200, { actor_id: 'sre-lead-01', role: 'SRE_APPROVER' });
    if (url.pathname === '/api/v1/copilot/capabilities') return writeJson(res, 200, defaultCapabilities());
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'GET') return writeJson(res, 200, [convSummary]);
    if (url.pathname === '/api/v1/copilot/conversations/conv-aba' && req.method === 'GET') {
      return writeJson(res, 200, makeConvDetail('conv-aba', {
        activeIncidentId: 'inc-A',
        convVersion: 1,
        incident: makeIncident('inc-A', 'DIAGNOSING', 1),
        title: 'ABA Conv',
      }));
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-aba/sync' && req.method === 'POST') {
      syncStage += 1;
      if (syncStage === 1) {
        return writeJson(res, 200, makeConvDetail('conv-aba', {
          activeIncidentId: 'inc-B',
          convVersion: 2,
          incident: makeIncident('inc-B', 'DIAGNOSING', 1),
          title: 'ABA Conv',
        }));
      }
      return writeJson(res, 200, makeConvDetail('conv-aba', {
        activeIncidentId: 'inc-A',
        convVersion: 3,
        incident: makeIncident('inc-A', 'DIAGNOSING', 2),
        title: 'ABA Conv',
      }));
    }
    if (url.pathname === '/api/v1/incidents/inc-A/traces') {
      incATraceCallCount += 1;
      const afterId = Number(url.searchParams.get('after_id') || '0');
      if (incATraceCallCount === 1) {
        // Hold first backfill to resolve late AFTER switching to inc-B!
        await new Promise((r) => { releaseLateIncABackfill = r; });
        return writeJson(res, 200, [{
          id: 50,
          incident_id: 'inc-A',
          agent_role: 'DB_AGENT',
          event_type: 'TOOL_RESULT',
          risk_tier: 'NONE',
          summary: 'LATE_IA_BACKFILL_50',
          payload: {},
          created_at: '2026-12-25T08:00:00Z',
        }]);
      }
      incAReconnects.push({ path: url.pathname + url.search, afterId });
      return writeJson(res, 200, []);
    }
    if (url.pathname === '/api/v1/incidents/inc-A/events') {
      const afterId = Number(url.searchParams.get('after_id') || '0');
      const lastEventId = String(req.headers['last-event-id'] || '');
      incAReconnects.push({ path: url.pathname + url.search, afterId, lastEventId });
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });
      if (syncStage === 0) {
        const ev = {
          id: 900,
          incident_id: 'inc-A',
          agent_role: 'DB_AGENT',
          event_type: 'TOOL_RESULT',
          risk_tier: 'NONE',
          summary: 'IA_TRACE_900',
          payload: {},
          created_at: '2026-12-25T08:00:01Z',
        };
        res.write(`id: 900\nevent: trace\ndata: ${JSON.stringify(ev)}\n\n`);
      } else {
        res.write(`event: complete\ndata: {}\n\n`);
        res.end();
      }
      return;
    }
    if (url.pathname === '/api/v1/incidents/inc-B/traces') {
      const afterId = Number(url.searchParams.get('after_id') || '0');
      incBRequests.push({ path: url.pathname + url.search, afterId });
      // Keep inc-B traces empty initially so late IA backfill contamination would immediately flip DOM state
      return writeJson(res, 200, []);
    }
    if (url.pathname === '/api/v1/incidents/inc-B/events') {
      const afterId = Number(url.searchParams.get('after_id') || '0');
      incBRequests.push({ path: url.pathname + url.search, afterId, lastEventId: req.headers['last-event-id'] || '' });
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });
      // Keep IB SSE open so stream_completed does not auto-trigger /sync before we release late IA backfill
      res.write(': keepalive\n\n');
      req.on('close', () => {});
      return;
    }
    return writeJson(res, 200, []);
  });

  const tab = await chrome.openTab(`${srv.origin}/copilot?conversation=conv-aba`);
  try {
    await tab.client.eval(`window.localStorage.clear(); window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    await tab.client.send('Page.navigate', { url: `${srv.origin}/copilot?conversation=conv-aba` });
    await waitFor(() => incBRequests.length > 0, 'switched to inc-B');
    // Release late inc-A backfill (TOOL_RESULT) while active incident is inc-B
    if (releaseLateIncABackfill) releaseLateIncABackfill();
    await sleep(400);

    const textOnB = await tab.client.eval(`document.body.innerText`);
    assert.equal(textOnB.includes('inc-B'), true, 'Active incident did not switch to inc-B');
    assert.equal(
      textOnB.includes('等待 Worker 认领执行'),
      true,
      'Late IA TOOL_RESULT backfill polluted IB empty toolTraces state!'
    );
    assert.equal(incBRequests.every((r) => r.afterId === 0), true, `Expected IB cursor 0, got ${JSON.stringify(incBRequests)}`);

    // Switch back to inc-A via manual sync button
    await tab.client.eval(`(() => {
      const btn = Array.from(document.querySelectorAll('button')).find(b => b.innerText.includes('同步状态'));
      if (btn) btn.click();
    })()`);
    await waitFor(() => syncStage >= 2, 'manual sync back to inc-A');
    await waitFor(
      () => incAReconnects.some((r) => r.afterId === 900 || r.lastEventId === '900'),
      'inc-A retained cursor 900',
      8000
    );
  } finally {
    await chrome.closeTab(tab);
    await srv.close();
  }
}

// =====================================================================
// Scenario 6 (A-02-BROWSER-3): IB SSE disconnect -> REST fallback recovers missed low-ID event
// =====================================================================
async function runA02Browser3(chrome) {
  let ibEventAttempts = 0;
  const ibTraceAfterIds = [];
  let ibEventsAfter5Delivered = false;
  let ibFinalAfter8Observed = false;
  let synced = false;
  const convSummary = makeConvSummary('conv-fb', 'inc-A', 'FB Conv', 'DIAGNOSING');

  const srv = await createHarnessServer(async (req, res, url) => {
    if (url.pathname === '/api/v1/health') return writeJson(res, 200, { status: 'ok', database: 'ok', redis: 'ok' });
    if (url.pathname === '/api/v1/auth/me') return writeJson(res, 200, { actor_id: 'sre-lead-01', role: 'SRE_APPROVER' });
    if (url.pathname === '/api/v1/copilot/capabilities') return writeJson(res, 200, defaultCapabilities());
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'GET') return writeJson(res, 200, [convSummary]);
    if (url.pathname === '/api/v1/copilot/conversations/conv-fb' && req.method === 'GET') {
      const incId = synced ? 'inc-B' : 'inc-A';
      return writeJson(res, 200, makeConvDetail('conv-fb', {
        activeIncidentId: incId,
        convVersion: synced ? 2 : 1,
        incident: makeIncident(incId, 'DIAGNOSING', 1),
        title: 'FB Conv',
      }));
    }
    if (url.pathname === '/api/v1/copilot/conversations/conv-fb/sync' && req.method === 'POST') {
      synced = true;
      return writeJson(res, 200, makeConvDetail('conv-fb', {
        activeIncidentId: 'inc-B',
        convVersion: 2,
        incident: makeIncident('inc-B', 'DIAGNOSING', 1),
        title: 'FB Conv',
      }));
    }
    if (url.pathname === '/api/v1/incidents/inc-A/traces') return writeJson(res, 200, []);
    if (url.pathname === '/api/v1/incidents/inc-A/events') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
      const ev = { id: 900, incident_id: 'inc-A', agent_role: 'DB_AGENT', event_type: 'TOOL_RESULT', risk_tier: 'NONE', summary: 'IA_900', payload: {}, created_at: '2026-12-25T08:00:01Z' };
      res.write(`id: 900\nevent: trace\ndata: ${JSON.stringify(ev)}\n\n`);
      return;
    }
    if (url.pathname === '/api/v1/incidents/inc-B/events') {
      ibEventAttempts += 1;
      const afterId = Number(url.searchParams.get('after_id') || '0');
      assert.equal(afterId < 900, true, `IB SSE leaked cursor 900: ${url.search}`);
      if (ibEventAttempts === 1) {
        // Send event 5 then abruptly drop connection (no complete event)
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        const ev = { id: 5, incident_id: 'inc-B', agent_role: 'DB_AGENT', event_type: 'TOOL_RESULT', risk_tier: 'NONE', summary: 'IB_FALLBACK_5', payload: {}, created_at: '2026-12-25T08:00:02Z' };
        res.write(`id: 5\nevent: trace\ndata: ${JSON.stringify(ev)}\n\n`);
        res.end();
        return;
      }
      // Fail subsequent SSE attempts to force REST fallback polling
      res.writeHead(502);
      res.end('Bad Gateway');
      return;
    }
    if (url.pathname === '/api/v1/incidents/inc-B/traces') {
      const afterId = Number(url.searchParams.get('after_id') || '0');
      ibTraceAfterIds.push(afterId);
      const all = [
        { id: 5, incident_id: 'inc-B', agent_role: 'DB_AGENT', event_type: 'TOOL_RESULT', risk_tier: 'NONE', summary: 'IB_FALLBACK_5', payload: {}, created_at: '2026-12-25T08:00:02Z' },
        { id: 8, incident_id: 'inc-B', agent_role: 'LOG_AGENT', event_type: 'TOOL_RESULT', risk_tier: 'NONE', summary: 'IB_FALLBACK_8', payload: {}, created_at: '2026-12-25T08:00:03Z' },
      ];
      // Deliver only id=5 during initial backfill so REST fallback must fetch id=8 via after_id=5!
      const filtered =
        ibEventAttempts === 0
          ? all.filter((e) => e.id === 5 && e.id > afterId)
          : all.filter((e) => e.id > afterId);
      if (afterId === 5 && filtered.some((e) => e.id === 8)) {
        ibEventsAfter5Delivered = true;
      }
      if (afterId === 8) {
        ibFinalAfter8Observed = true;
      }
      return writeJson(res, 200, filtered);
    }
    if (url.pathname === '/api/v1/incidents/inc-B') {
      return writeJson(res, 200, makeIncident('inc-B', 'RESOLVED', 2));
    }
    return writeJson(res, 200, []);
  });

  const tab = await chrome.openTab(`${srv.origin}/copilot?conversation=conv-fb`);
  try {
    await tab.client.eval(`window.localStorage.clear(); window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    await tab.client.send('Page.navigate', { url: `${srv.origin}/copilot?conversation=conv-fb` });
    await waitFor(
      () => ibEventsAfter5Delivered && ibFinalAfter8Observed,
      'REST fallback advanced inc-B cursor 0 -> 5 -> 8',
      15000
    );
    await waitFor(
      () => tab.client.eval(`document.body.innerText.includes('inc-B') && !document.body.innerText.includes('等待 Worker 认领执行')`),
      'inc-B cleared waiting placeholder after REST fallback',
      8000
    );
    assert.equal(ibTraceAfterIds.every((id) => id < 900), true, `Foreign cursor 900 leaked to IB traces: ${JSON.stringify(ibTraceAfterIds)}`);
    assert.equal(ibTraceAfterIds.includes(0), true, `Expected initial cursor 0, got ${JSON.stringify(ibTraceAfterIds)}`);
    assert.equal(ibTraceAfterIds.includes(5), true, `Expected REST fallback after_id=5, got ${JSON.stringify(ibTraceAfterIds)}`);
    assert.equal(ibTraceAfterIds.includes(8), true, `Expected final terminal backfill after_id=8, got ${JSON.stringify(ibTraceAfterIds)}`);
  } finally {
    await chrome.closeTab(tab);
    await srv.close();
  }
}

// =====================================================================
// Scenario 7 (F-B3-01-BROWSER-SEND): Real gateway errors preserve Idempotency-Key
// =====================================================================
const FB301_GATEWAY_SHAPES = [
  { label: 'HTML_502', status: 502, contentType: 'text/html; charset=utf-8', body: '<html><head><title>502 Bad Gateway</title></head><body>nginx</body></html>' },
  { label: 'HTML_503', status: 503, contentType: 'text/html; charset=utf-8', body: '<html><head><title>503 Service Temporarily Unavailable</title></head><body>nginx</body></html>' },
  { label: 'HTML_504', status: 504, contentType: 'text/html; charset=utf-8', body: '<html><head><title>504 Gateway Time-out</title></head><body>nginx</body></html>' },
  { label: 'TEXT_503', status: 503, contentType: 'text/plain; charset=utf-8', body: 'Service Temporarily Unavailable' },
  { label: 'JSON_503_NO_STATUS', status: 503, contentType: 'application/json; charset=utf-8', body: JSON.stringify({ detail: 'Upstream backend restarting' }) },
];

async function runFB301BrowserSend(chrome) {
  const attemptsByConv = new Map();
  const convs = FB301_GATEWAY_SHAPES.map((s, i) => makeConvSummary(`conv-gw-${i}`, null, `GW ${s.label}`));

  const srv = await createHarnessServer(async (req, res, url, body) => {
    if (url.pathname === '/api/v1/health') return writeJson(res, 200, { status: 'ok', database: 'ok', redis: 'ok' });
    if (url.pathname === '/api/v1/auth/me') return writeJson(res, 200, { actor_id: 'sre-lead-01', role: 'SRE_APPROVER' });
    if (url.pathname === '/api/v1/copilot/capabilities') return writeJson(res, 200, defaultCapabilities());
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'GET') return writeJson(res, 200, convs);
    const getM = url.pathname.match(/^\/api\/v1\/copilot\/conversations\/(conv-gw-\d+)$/);
    if (getM && req.method === 'GET') return writeJson(res, 200, makeConvDetail(getM[1], { title: getM[1] }));
    const msgM = url.pathname.match(/^\/api\/v1\/copilot\/conversations\/(conv-gw-(\d+))\/messages$/);
    if (msgM && req.method === 'POST') {
      const convId = msgM[1];
      const idx = Number(msgM[2]);
      const opId = String(req.headers['idempotency-key'] || body?.operation_id || '');
      const list = attemptsByConv.get(convId) || [];
      list.push(opId);
      attemptsByConv.set(convId, list);
      if (list.length === 1) {
        const shape = FB301_GATEWAY_SHAPES[idx];
        res.writeHead(shape.status, { 'Content-Type': shape.contentType });
        res.end(shape.body);
        return;
      }
      return writeJson(res, 200, {
        conversation: convs[idx],
        user_message: { id: list.length * 10, conversation_id: convId, role: 'user', message_type: 'query', content: body?.content, metadata_json: {}, created_at: '2026-12-25T08:00:01Z' },
        assistant_message: { id: list.length * 10 + 1, conversation_id: convId, role: 'assistant', message_type: 'plan', content: 'ok', metadata_json: {}, created_at: '2026-12-25T08:00:01Z' },
        incident: null,
        operation_id: opId,
        operation_status: 'COMPLETED',
        idempotent_replay: list.length === 2,
      });
    }
    return writeJson(res, 200, []);
  });

  const failures = [];
  const tab = await chrome.openTab(`${srv.origin}/copilot?conversation=conv-gw-0`);
  try {
    await tab.client.eval(`window.localStorage.clear(); window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    for (let i = 0; i < FB301_GATEWAY_SHAPES.length; i += 1) {
      const shape = FB301_GATEWAY_SHAPES[i];
      const convId = `conv-gw-${i}`;
      const queryText = `排查 order-ledger 网关故障 ${shape.label}`;
      await tab.client.send('Page.navigate', { url: `${srv.origin}/copilot?conversation=${convId}` });
      await waitForSelector(tab.client, '[data-testid="copilot-input"]');
      await waitFor(() => tab.client.eval(`document.body.innerText.includes('sre-lead-01')`), `auth ${shape.label}`);
      await waitFor(() => tab.client.eval(`document.body.innerText.includes(${JSON.stringify(convId)}) || document.querySelector('[data-testid="copilot-conv-${convId}"]') !== null`), `conv ${shape.label}`);

      // Attempt 1 -> gateway error
      await setInputValue(tab.client, '[data-testid="copilot-input"]', queryText);
      await clickSelector(tab.client, '[data-testid="copilot-send-btn"]');
      await waitFor(() => (attemptsByConv.get(convId) || []).length === 1, `send1 ${shape.label}`);
      await waitFor(() => tab.client.eval(`!document.querySelector('[data-testid="copilot-send-btn"]').disabled`), `send1 unlocked ${shape.label}`);

      // Attempt 2 -> retry same message (must reuse exact opId)
      await clickSelector(tab.client, '[data-testid="copilot-send-btn"]');
      await waitFor(() => (attemptsByConv.get(convId) || []).length === 2, `send2 ${shape.label}`);
      await waitFor(() => tab.client.eval(`document.querySelector('[data-testid="copilot-input"]').value === ''`), `send2 succeeded ${shape.label}`);

      // Attempt 3 -> independent new same-content submission (must get fresh opId)
      await setInputValue(tab.client, '[data-testid="copilot-input"]', queryText);
      await clickSelector(tab.client, '[data-testid="copilot-send-btn"]');
      await waitFor(() => (attemptsByConv.get(convId) || []).length === 3, `send3 ${shape.label}`);

      const ops = attemptsByConv.get(convId) || [];
      if (!ops[0] || ops[1] !== ops[0]) {
        failures.push(`${shape.label}: lost opId across retry (${ops[0]} -> ${ops[1]})`);
      } else if (ops[2] === ops[1]) {
        failures.push(`${shape.label}: consumed opId was not cleared after 200 (${ops[1]} === ${ops[2]})`);
      }
    }
    assert.equal(failures.length, 0, failures.join(' | '));
  } finally {
    await chrome.closeTab(tab);
    await srv.close();
  }
}

// =====================================================================
// Scenario 8 (F-B3-01-BROWSER-CREATE): Explicit new-conv gateway errors preserve Idempotency-Key
// =====================================================================
async function runFB301BrowserCreate(chrome) {
  let activeShapeIdx = 0;
  let attemptsForShape = [];
  let seq = 1;
  const created = [];

  const srv = await createHarnessServer(async (req, res, url, body) => {
    if (url.pathname === '/api/v1/health') return writeJson(res, 200, { status: 'ok', database: 'ok', redis: 'ok' });
    if (url.pathname === '/api/v1/auth/me') return writeJson(res, 200, { actor_id: 'sre-lead-01', role: 'SRE_APPROVER' });
    if (url.pathname === '/api/v1/copilot/capabilities') return writeJson(res, 200, defaultCapabilities());
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'GET') return writeJson(res, 200, created);
    if (url.pathname === '/api/v1/copilot/conversations' && req.method === 'POST') {
      const key = String(req.headers['idempotency-key'] || body?.idempotency_key || '');
      attemptsForShape.push(key);
      if (attemptsForShape.length === 1) {
        const shape = FB301_GATEWAY_SHAPES[activeShapeIdx];
        res.writeHead(shape.status, { 'Content-Type': shape.contentType });
        res.end(shape.body);
        return;
      }
      const c = makeConvSummary(`conv-new-gw-${seq++}`, null, `Created ${seq}`);
      created.push(c);
      return writeJson(res, 201, c);
    }
    const getM = url.pathname.match(/^\/api\/v1\/copilot\/conversations\/([^/]+)$/);
    if (getM && req.method === 'GET') return writeJson(res, 200, makeConvDetail(getM[1], { title: getM[1] }));
    return writeJson(res, 200, []);
  });

  const failures = [];
  const tab = await chrome.openTab(`${srv.origin}/copilot`);
  try {
    await tab.client.eval(`window.localStorage.clear(); window.sessionStorage.clear(); window.sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER');`);
    for (let i = 0; i < FB301_GATEWAY_SHAPES.length; i += 1) {
      activeShapeIdx = i;
      attemptsForShape = [];
      const shape = FB301_GATEWAY_SHAPES[i];
      await tab.client.send('Page.navigate', { url: `${srv.origin}/copilot` });
      await waitForSelector(tab.client, '[data-testid="copilot-new-conversation-btn"]');
      await waitFor(() => tab.client.eval(`document.body.innerText.includes('sre-lead-01')`), `auth ${shape.label}`);

      // Click 1 -> gateway error
      await clickSelector(tab.client, '[data-testid="copilot-new-conversation-btn"]');
      await waitFor(() => attemptsForShape.length === 1, `create1 ${shape.label}`);
      await sleep(150);

      // Click 2 -> retry (must reuse exact Idempotency-Key)
      await clickSelector(tab.client, '[data-testid="copilot-new-conversation-btn"]');
      await waitFor(() => attemptsForShape.length === 2, `create2 ${shape.label}`);
      await waitFor(() => tab.client.eval(`window.location.search.includes('conv-new-gw-')`), `create2 navigated ${shape.label}`);
      await waitFor(() => tab.client.eval(`document.body.innerText.includes(${JSON.stringify(`conv-new-gw-${seq - 1}`)}) || document.body.innerText.includes('暂无会话') === false`), `create2 settled ${shape.label}`);
      await sleep(200);

      // Click 3 -> independent new conversation (must get fresh Idempotency-Key)
      await clickSelector(tab.client, '[data-testid="copilot-new-conversation-btn"]');
      await waitFor(() => attemptsForShape.length === 3, `create3 ${shape.label}`);

      if (!attemptsForShape[0] || attemptsForShape[1] !== attemptsForShape[0]) {
        failures.push(`${shape.label}: lost create key across retry (${attemptsForShape[0]} -> ${attemptsForShape[1]})`);
      } else if (attemptsForShape[2] === attemptsForShape[1]) {
        failures.push(`${shape.label}: consumed create key not cleared after 201 (${attemptsForShape[1]} === ${attemptsForShape[2]})`);
      }
    }
    assert.equal(failures.length, 0, failures.join(' | '));
  } finally {
    await chrome.closeTab(tab);
    await srv.close();
  }
}

async function main() {
  CHROME_PATH = resolveBrowserPath(cliOpts.browserPath);
  DIST_DIR = resolveDistDir(cliOpts.distDir);

  console.log(`=== Batch 3 / 3.1 Real Chromium E2E (mode=${MODE}) ===`);
  console.log(`CONFIG: browser=${CHROME_PATH} dist=${DIST_DIR} bind=${formatOriginHost(BIND.host)}:${BIND.port}`);
  const chrome = await launchChrome();
  const scenarios =
    MODE === 'red'
      ? [
          ['A-01-BROWSER-1 (2-tab localStorage non-erasure & reload)', runA01Browser1],
          ['A-01-BROWSER-2 (explicit new conversation idempotency)', runA01Browser2],
          ['A-02-BROWSER-1 (same-conv IA(900)->IB(9) SSE cursor isolation)', runA02Browser1],
        ]
      : MODE === 'fb301'
        ? [
            ['F-B3-01-BROWSER-SEND (HTML 502/503/504, text 503, JSON 503 retry key retention)', runFB301BrowserSend],
            ['F-B3-01-BROWSER-CREATE (HTML 502/503/504, text 503, JSON 503 explicit create retry key retention)', runFB301BrowserCreate],
          ]
        : [
            ['A-01-BROWSER-1 (2-tab localStorage non-erasure & reload)', runA01Browser1],
            ['A-01-BROWSER-2 (explicit new conversation idempotency)', runA01Browser2],
            ['A-01-BROWSER-3 (cross-actor isolation in shared localStorage)', runA01Browser3],
            ['A-02-BROWSER-1 (same-conv IA(900)->IB(9) SSE cursor isolation)', runA02Browser1],
            ['A-02-BROWSER-2 (IA->IB->IA cursor retention & late backfill drop)', runA02Browser2],
            ['A-02-BROWSER-3 (IB SSE disconnect -> REST fallback integrity)', runA02Browser3],
            ['F-B3-01-BROWSER-SEND (HTML 502/503/504, text 503, JSON 503 retry key retention)', runFB301BrowserSend],
            ['F-B3-01-BROWSER-CREATE (HTML 502/503/504, text 503, JSON 503 explicit create retry key retention)', runFB301BrowserCreate],
          ];

  let failed = 0;
  try {
    for (const [name, fn] of scenarios) {
      try {
        await fn(chrome);
        console.log(`PASS: ${name}`);
      } catch (err) {
        failed += 1;
        console.log(`FAIL: ${name} -> ${err.message}`);
      }
    }
  } finally {
    await chrome.cleanup();
  }
  console.log(`SUMMARY: total=${scenarios.length} pass=${scenarios.length - failed} fail=${failed}`);
  process.exit(failed === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error('HARNESS_ERROR:', err);
  process.exit(2);
});
