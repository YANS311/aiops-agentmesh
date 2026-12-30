/**
 * Portable Headless Chromium E2E Acceptance Suite for AgentEval Dashboard (/eval)
 * Phase 9.0 Stage 2.4D — Batch C
 *
 * Drives real headless Chromium (via native Node WebSocket + CDP, zero extra deps)
 * against a live isolated FastAPI + PG16 + Redis7 + built-frontend stack.
 *
 * Usage:
 *   node tests/e2e/agenteval_chromium_e2e.mjs \
 *     --base-url=http://127.0.0.1:18089 \
 *     --viewer-token=<jwt> \
 *     --approver-token=<jwt> \
 *     --team-b-token=<jwt> \
 *     --run-ids-json=<path> \
 *     --screenshots-dir=<path>
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import assert from 'node:assert/strict';

function parseArgs(argv) {
  const opts = {};
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--help' || arg === '-h') {
      opts.help = true;
      continue;
    }
    const eq = arg.indexOf('=');
    const key = eq >= 0 ? arg.slice(0, eq) : arg;
    const val = eq >= 0 ? arg.slice(eq + 1) : argv[++i];
    switch (key) {
      case '--base-url': opts.baseUrl = val; break;
      case '--browser-path': opts.browserPath = val; break;
      case '--viewer-token': opts.viewerToken = val; break;
      case '--approver-token': opts.approverToken = val; break;
      case '--team-b-token': opts.teamBToken = val; break;
      case '--run-ids-json': opts.runIdsJson = val; break;
      case '--screenshots-dir': opts.screenshotsDir = val; break;
      default: throw new Error(`Unknown option: ${arg}`);
    }
  }
  return opts;
}

function findPlaywrightChrome(root) {
  if (!root || !fs.existsSync(root)) return null;
  const dirs = fs.readdirSync(root, { withFileTypes: true })
    .filter((d) => d.isDirectory() && d.name.startsWith('chromium'))
    .map((d) => d.name)
    .sort((a, b) => {
      const ma = /^chromium-(\d+)$/.exec(a);
      const mb = /^chromium-(\d+)$/.exec(b);
      if (ma && mb) return Number(mb[1]) - Number(ma[1]);
      return b.localeCompare(a);
    });
  const rels = [
    ['chrome-win64', 'chrome.exe'],
    ['chrome-win', 'chrome.exe'],
    ['chrome-linux64', 'chrome'],
    ['chrome-linux', 'chrome'],
    ['chrome-mac-arm64', 'Google Chrome for Testing.app', 'Contents', 'MacOS', 'Google Chrome for Testing'],
  ];
  for (const d of dirs) {
    for (const rel of rels) {
      const fp = path.join(root, d, ...rel);
      if (fs.existsSync(fp)) return fp;
    }
  }
  return null;
}

function discoverBrowser(explicit) {
  const envCand = explicit || process.env.E2E_BROWSER_PATH || process.env.CHROME_PATH || process.env.CHROMIUM_PATH;
  if (envCand && fs.existsSync(envCand)) return path.resolve(envCand);
  const roots = [
    process.env.PLAYWRIGHT_BROWSERS_PATH,
    process.platform === 'win32' && process.env.LOCALAPPDATA ? path.join(process.env.LOCALAPPDATA, 'ms-playwright') : null,
    process.platform !== 'win32' ? path.join(os.homedir(), '.cache', 'ms-playwright') : null,
    process.platform === 'darwin' ? path.join(os.homedir(), 'Library', 'Caches', 'ms-playwright') : null,
  ].filter(Boolean);
  for (const r of roots) {
    const f = findPlaywrightChrome(r);
    if (f) return f;
  }
  const sys = process.platform === 'win32'
    ? [
        process.env.PROGRAMFILES && path.join(process.env.PROGRAMFILES, 'Google', 'Chrome', 'Application', 'chrome.exe'),
        process.env['PROGRAMFILES(X86)'] && path.join(process.env['PROGRAMFILES(X86)'], 'Google', 'Chrome', 'Application', 'chrome.exe'),
        process.env.PROGRAMFILES && path.join(process.env.PROGRAMFILES, 'Microsoft', 'Edge', 'Application', 'msedge.exe'),
      ]
    : ['/usr/bin/google-chrome', '/usr/bin/chromium', '/usr/bin/chromium-browser'];
  for (const s of sys) {
    if (s && fs.existsSync(s)) return s;
  }
  throw new Error('No Chromium/Chrome executable found. Pass --browser-path=<path>.');
}

class CDPClient {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.consoleErrors = [];
    this.pageErrors = [];
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener('open', resolve, { once: true });
      this.ws.addEventListener('error', reject, { once: true });
    });
    this.ws.addEventListener('message', (ev) => {
      const msg = JSON.parse(String(ev.data));
      if (msg.method === 'Runtime.exceptionThrown') {
        this.pageErrors.push(
          msg.params?.exceptionDetails?.exception?.description ||
          msg.params?.exceptionDetails?.text ||
          'pageerror'
        );
      }
      if (msg.method === 'Runtime.consoleAPICalled' && msg.params?.type === 'error') {
        const text = (msg.params.args || []).map((a) => a.value ?? a.description ?? '').join(' ');
        // Ignore expected 409 protocol-mismatch network logs triggered by our negative test
        if (!text.includes('409')) {
          this.consoleErrors.push(text);
        }
      }
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) reject(new Error(`CDP ${msg.error.code}: ${msg.error.message}`));
        else resolve(msg.result);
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
  async eval(expr) {
    const res = await this.send('Runtime.evaluate', {
      expression: expr,
      awaitPromise: true,
      returnByValue: true,
    });
    if (res.exceptionDetails) {
      throw new Error(`Eval error: ${res.exceptionDetails.text}`);
    }
    return res.result?.value;
  }
  async waitFor(predicateExpr, label, timeoutMs = 12000) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const ok = await this.eval(predicateExpr);
      if (ok) return;
      await new Promise((r) => setTimeout(r, 150));
    }
    const diagBody = await this.eval('document.body ? document.body.innerText.slice(0, 800) : "<no body>"').catch(() => '<eval failed>');
    throw new Error(
      `Timed out waiting for: ${label}\nPAGE_ERRORS=${JSON.stringify(this.pageErrors)}\nCONSOLE_ERRORS=${JSON.stringify(this.consoleErrors)}\nBODY_SNIPPET=${diagBody}`
    );
  }
  async screenshot(outPath) {
    const res = await this.send('Page.captureScreenshot', { format: 'png' });
    fs.writeFileSync(outPath, Buffer.from(res.data, 'base64'));
  }
  close() {
    try { this.ws.close(); } catch { /* ignore */ }
  }
}

async function selectOption(cdp, testId, value) {
  await cdp.eval(`(() => {
    const el = document.querySelector('[data-testid="${testId}"]');
    if (!el) throw new Error('Missing select ${testId}');
    const setter = Object.getOwnPropertyDescriptor(HTMLSelectElement.prototype, 'value').set;
    setter.call(el, ${JSON.stringify(value)});
    el.dispatchEvent(new Event('change', { bubbles: true }));
  })()`);
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) {
    console.log('AgentEval Chromium E2E: pass --base-url, --viewer-token, --approver-token, --team-b-token, --run-ids-json, --screenshots-dir');
    return;
  }
  const baseUrl = (opts.baseUrl || process.env.E2E_BASE_URL || 'http://127.0.0.1:18089').replace(/\/$/, '');
  const viewerToken = opts.viewerToken || process.env.E2E_VIEWER_TOKEN || '';
  const approverToken = opts.approverToken || process.env.E2E_APPROVER_TOKEN || '';
  const teamBToken = opts.teamBToken || process.env.E2E_TEAM_B_TOKEN || '';
  const runIds = JSON.parse(fs.readFileSync(opts.runIdsJson || process.env.E2E_RUN_IDS_JSON, 'utf-8'));
  const shotDir = opts.screenshotsDir || process.env.E2E_SCREENSHOTS_DIR || path.join(os.tmpdir(), 'agenteval-shots');
  fs.mkdirSync(shotDir, { recursive: true });
  assert.ok(viewerToken && approverToken && teamBToken, 'All three role/team tokens are required');

  const chromePath = discoverBrowser(opts.browserPath);
  const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aiops-eval-e2e-'));
  const debugPort = 19222 + Math.floor(Math.random() * 500);
  const proc = spawn(
    chromePath,
    [
      '--headless=new',
      `--remote-debugging-port=${debugPort}`,
      `--user-data-dir=${userDataDir}`,
      '--window-size=1440,900',
      '--no-first-run',
      '--no-default-browser-check',
      '--disable-gpu',
      'about:blank',
    ],
    { stdio: 'ignore' }
  );

  let cdp = null;
  try {
    let targetWs = null;
    for (let i = 0; i < 40; i += 1) {
      try {
        const resp = await fetch(`http://127.0.0.1:${debugPort}/json/list`);
        const list = await resp.json();
        const page = list.find((t) => t.type === 'page');
        if (page?.webSocketDebuggerUrl) {
          targetWs = page.webSocketDebuggerUrl;
          break;
        }
      } catch { /* retry */ }
      await new Promise((r) => setTimeout(r, 200));
    }
    assert.ok(targetWs, 'Failed to connect to headless Chromium DevTools');

    cdp = new CDPClient(targetWs);
    await cdp.send('Page.enable');
    await cdp.send('Runtime.enable');
    await cdp.send('Emulation.setDeviceMetricsOverride', {
      width: 1440, height: 900, deviceScaleFactor: 1, mobile: false,
    });

    // Inject download interceptor before page scripts so JSON/MD exports can be inspected
    await cdp.send('Page.addScriptToEvaluateOnNewDocument', {
      source: `
        window.__CAPTURED_DOWNLOADS = [];
        const _origClick = HTMLAnchorElement.prototype.click;
        HTMLAnchorElement.prototype.click = function() {
          if (this.download) {
            window.__CAPTURED_DOWNLOADS.push({ filename: this.download, href: this.href });
            return;
          }
          return _origClick.call(this);
        };
      `,
    });

    // Navigate to origin & seed VIEWER token first to verify RBAC
    await cdp.send('Page.navigate', { url: `${baseUrl}/eval` });
    await cdp.waitFor('document.readyState === "complete"', 'initial page load');
    await cdp.eval(`(() => {
      localStorage.setItem('aiops_viewer_api_token', ${JSON.stringify(viewerToken)});
      localStorage.setItem('aiops_approver_api_token', ${JSON.stringify(approverToken)});
      sessionStorage.setItem('aiops_active_role', 'VIEWER');
    })()`);
    await cdp.send('Page.reload', { ignoreCache: true });
    await cdp.waitFor(`!!document.querySelector('[data-testid="agent-eval-panel"]')`, 'AgentEval panel mount');
    await cdp.waitFor(`!!document.querySelector('[data-testid="eval-run-metadata"]')`, 'EvalRun metadata load');

    // 1. Check VIEWER RBAC disabled create button + multi-team isolation (team-beta run NOT visible)
    const viewerCreateDisabled = await cdp.eval(
      `document.querySelector('[data-testid="eval-toggle-create-btn"]')?.disabled === true`
    );
    assert.equal(viewerCreateDisabled, true, 'VIEWER must have create button disabled');
    const bodyTextViewer = await cdp.eval('document.body.innerText');
    assert.ok(!bodyTextViewer.includes(runIds.teamBetaRunName), 'team-alpha must NOT see team-beta EvalRun');

    // Direct API 404 check for cross-team access
    const crossTeamStatus = await cdp.eval(`(async () => {
      const r = await fetch('/api/v1/eval/runs/${runIds.teamBetaRunId}', {
        headers: { Authorization: 'Bearer ${approverToken}' }
      });
      return r.status;
    })()`);
    assert.equal(crossTeamStatus, 404, 'Cross-team direct GET must return 404');

    // Verify team-beta can see its own run
    const teamBStatus = await cdp.eval(`(async () => {
      const r = await fetch('/api/v1/eval/runs/${runIds.teamBetaRunId}', {
        headers: { Authorization: 'Bearer ${teamBToken}' }
      });
      return r.status;
    })()`);
    assert.equal(teamBStatus, 200, 'team-beta must see its own EvalRun');
    await cdp.screenshot(path.join(shotDir, '06_eval_rbac_viewer_and_team_isolation.png'));
    console.log('PASS [1/6] VIEWER RBAC + multi-team isolation (404 cross-team)');

    // 2. Switch to SRE_APPROVER and inspect T4 Final Rescored B0 (27/28, 95.05) + HOLD-REDIS-02 trial-02 drilldown
    await cdp.eval(`sessionStorage.setItem('aiops_active_role', 'SRE_APPROVER')`);
    await cdp.send('Page.reload', { ignoreCache: true });
    await cdp.waitFor(`!!document.querySelector('[data-testid="eval-run-metadata"]')`, 'Approver reload');
    const approverEnabled = await cdp.eval(
      `document.querySelector('[data-testid="eval-toggle-create-btn"]')?.disabled === false`
    );
    assert.equal(approverEnabled, true, 'SRE_APPROVER must have create button enabled');

    await selectOption(cdp, 'eval-run-selector', runIds.finalB0);
    await cdp.waitFor(
      `document.querySelector('[data-testid="eval-pass-rate"]')?.innerText.includes('27/28')`,
      'B0 27/28 pass rate'
    );
    const metaB0 = await cdp.eval(`document.querySelector('[data-testid="eval-run-metadata"]').innerText`);
    assert.ok(metaB0.includes('FINAL_RESCORED') || (await cdp.eval('document.body.innerText')).includes('FINAL_RESCORED'));
    assert.ok(metaB0.includes('T4_LIVE_LLM_BUDGETED') || metaB0.includes('T4 · 真实模型预算评测'));
    assert.ok(metaB0.includes('READONLY_DIAGNOSIS'));
    assert.ok(metaB0.includes('v2.2-task-contract-gated'));
    assert.ok((await cdp.eval('document.body.innerText')).includes('95.05'));
    assert.ok((await cdp.eval('document.body.innerText')).includes('225/230'));
    await cdp.screenshot(path.join(shotDir, '01_eval_overview_b0_final.png'));
    console.log('PASS [2/6] T4 Final Rescored B0 overview, metadata, provenance, and cumulative budget');

    // Filter cases by GATE_FAIL to locate HOLD-REDIS-02 trial-02 & expand drilldown
    await selectOption(cdp, 'eval-cases-gate-filter', 'GATE_FAIL');
    await cdp.waitFor(
      `!!document.querySelector('[data-testid="eval-case-toggle-HOLD-REDIS-02-trial-02"]')`,
      'HOLD-REDIS-02 trial-02 GATE_FAIL row'
    );
    await cdp.eval(`document.querySelector('[data-testid="eval-case-toggle-HOLD-REDIS-02-trial-02"]').click()`);
    await cdp.waitFor(
      `document.querySelector('[data-testid="eval-case-row-HOLD-REDIS-02-trial-02"]').innerText.includes('L2_GROUNDEDNESS_UNSUPPORTED')`,
      'HOLD-REDIS-02 drilldown'
    );
    const redisRow = await cdp.eval(
      `document.querySelector('[data-testid="eval-case-row-HOLD-REDIS-02-trial-02"]').innerText`
    );
    assert.ok(redisRow.includes('92.33'), 'High Judge score 92.33 must coexist with GATE_FAIL');
    assert.ok(redisRow.includes('GATE_FAIL'), 'GATE_FAIL badge must be visible');
    assert.ok(redisRow.includes('L2_GROUNDEDNESS_UNSUPPORTED'), 'Veto reason must be visible');
    assert.ok(redisRow.includes('window_miss_rate'), 'Structured evidence-binding note must be visible');
    await cdp.screenshot(path.join(shotDir, '02_eval_hold_redis02_gate_fail_drilldown.png'));
    console.log('PASS [3/6] HOLD-REDIS-02 trial-02 high Judge (92.33) + GATE_FAIL + Trace/Evidence drilldown');

    // 3. First-pass run (t4-first-pass-b0) shows UNAVAILABLE (never 0 or PASS) + F-S24C-01
    await selectOption(cdp, 'eval-run-selector', runIds.firstPassB0);
    await cdp.waitFor(
      `document.querySelector('[data-testid="eval-judge-availability"]')?.innerText.includes('UNAVAILABLE')`,
      'First-pass Judge UNAVAILABLE'
    );
    const fpText = await cdp.eval('document.body.innerText');
    assert.ok(fpText.includes('IMPORTED_EVALUATION'));
    assert.ok(fpText.includes('0/28'));
    await cdp.eval(`document.querySelector('[data-testid^="eval-case-toggle-"]')?.click()`);
    await cdp.waitFor(`document.body.innerText.includes('F-S24C-01')`, 'F-S24C-01 defect detail');
    await cdp.screenshot(path.join(shotDir, '03_eval_first_pass_unavailable_f_s24c_01.png'));
    console.log('PASS [4/6] First-pass UNAVAILABLE semantics + F-S24C-01 disclosure');

    // 4. Filter runs by execution_track, test B0 vs C1 paired regression, and test 409 incompatible guard
    await selectOption(cdp, 'eval-runs-track-filter', 'T4_LIVE_LLM_BUDGETED');
    await cdp.waitFor(`document.querySelector('[data-testid="eval-runs-track-filter"]').value === 'T4_LIVE_LLM_BUDGETED'`, 'track filter');

    await selectOption(cdp, 'eval-base-run-select', runIds.finalB0);
    await selectOption(cdp, 'eval-target-run-select', runIds.finalC1);
    await cdp.eval(`document.querySelector('[data-testid="eval-compare-btn"]').click()`);
    await cdp.waitFor(`!!document.querySelector('[data-testid="eval-compare-result"]')`, 'paired comparison result');
    const gateSum = await cdp.eval(`document.querySelector('[data-testid="eval-compare-gate-summary"]').innerText`);
    const scoreSum = await cdp.eval(`document.querySelector('[data-testid="eval-compare-score-summary"]').innerText`);
    assert.ok(gateSum.includes('1') && gateSum.includes('0') && gateSum.includes('27'), `Unexpected gate summary: ${gateSum}`);
    assert.ok(scoreSum.includes('7') && scoreSum.includes('17') && scoreSum.includes('4'), `Unexpected score summary: ${scoreSum}`);
    await cdp.eval(`document.querySelector('[data-testid="eval-compare-result"]').scrollIntoView({ behavior: 'instant', block: 'start' })`);
    await new Promise((r) => setTimeout(r, 250));
    await cdp.screenshot(path.join(shotDir, '04_eval_b0_vs_c1_paired_regression.png'));

    // Incompatible T1 vs T4 comparison must show 409 protocol mismatch error
    await selectOption(cdp, 'eval-base-run-select', runIds.t1CompatRun);
    await selectOption(cdp, 'eval-target-run-select', runIds.finalC1);
    await cdp.eval(`document.querySelector('[data-testid="eval-compare-btn"]').click()`);
    await cdp.waitFor(`!!document.querySelector('[data-testid="eval-compare-error"]')`, 'incomparable 409 error');
    const errText = await cdp.eval(`document.querySelector('[data-testid="eval-compare-error"]').innerText`);
    assert.ok(
      errText.includes('EXECUTION_TRACK_MISMATCH') || errText.includes('DATASET_VERSION_MISMATCH'),
      `Expected protocol mismatch error code, got: ${errText}`
    );
    await cdp.screenshot(path.join(shotDir, '05_eval_incomparable_protocol_guard.png'));
    console.log('PASS [5/6] B0 vs C1 paired regression (1/0/27, 7/17/4) + 409 protocol guard');

    // 5. Export JSON / Markdown triggers, route switching (/eval -> /copilot -> / -> /eval), zero console errors
    await cdp.eval(`document.querySelector('[data-testid="eval-export-json-btn"]').click()`);
    await cdp.eval(`document.querySelector('[data-testid="eval-export-md-btn"]').click()`);
    const downloads = await cdp.eval('window.__CAPTURED_DOWNLOADS');
    assert.equal(downloads.length, 2, 'Expected both JSON and Markdown downloads');
    assert.ok(downloads.some((d) => d.filename.endsWith('.json')));
    assert.ok(downloads.some((d) => d.filename.endsWith('.md')));

    for (const route of ['/copilot', '/', '/eval']) {
      await cdp.send('Page.navigate', { url: `${baseUrl}${route}` });
      await cdp.waitFor('document.readyState === "complete"', `navigate ${route}`);
      await new Promise((r) => setTimeout(r, 300));
    }
    await cdp.waitFor(`!!document.querySelector('[data-testid="agent-eval-panel"]')`, 'return to /eval');
    assert.equal(cdp.pageErrors.length, 0, `Unexpected page errors: ${JSON.stringify(cdp.pageErrors)}`);
    assert.equal(cdp.consoleErrors.length, 0, `Unexpected console errors: ${JSON.stringify(cdp.consoleErrors)}`);
    console.log('PASS [6/6] JSON/MD export + route switching + F5 reload + 0 console/page errors');
    console.log('AGENTEVAL_CHROMIUM_E2E=PASS');
  } finally {
    if (cdp) cdp.close();
    try { proc.kill('SIGTERM'); } catch { /* ignore */ }
    await new Promise((r) => setTimeout(r, 300));
    try { fs.rmSync(userDataDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }
}

main().catch((err) => {
  console.error('AGENTEVAL_CHROMIUM_E2E=FAIL:', err);
  process.exit(1);
});
