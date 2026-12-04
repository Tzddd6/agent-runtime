// Browser-driven offline order_service acceptance against a running standalone aiosd.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { createHash } = require('node:crypto');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const { chromium } = require('playwright');

const base = process.env.AIOS_BROWSER_BASE;
const target = new URL(base);
assert(target.protocol === 'http:' && target.hostname === '127.0.0.1' && target.port && target.origin === base);
const python = process.env.AIOS_TEST_PYTHON || 'python3';

async function run() {
  const browser = await chromium.launch({
    executablePath: process.env.AIOS_EDGE_BIN,
    headless: true,
  });
  const tempRoot = await fs.realpath(os.tmpdir());
  const tmp = await fs.mkdtemp(path.join(tempRoot, 'aios-engineering-browser-'));
  try {
    const context = await browser.newContext({ acceptDownloads: true });
    await context.route('**/*', route => route.request().url().startsWith(base + '/') ? route.continue() : route.abort());
    const page = await context.newPage();
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.goto(base + '/console/');
    const submit = page.getByRole('button', { name: '运行离线修复演示' });
    await submit.waitFor();
    assert.match(await page.locator('#presetHint').textContent(), /固定补丁/);
    const [acceptance] = await Promise.all([
      page.waitForResponse(response => response.url() === base + '/api/jobs' && response.request().method() === 'POST'),
      submit.click(),
    ]);
    assert.equal(acceptance.status(), 200);
    assert.equal(acceptance.request().postDataJSON().deterministic_stub, true);
    const { id } = await acceptance.json();
    const verdict = page.locator('#engVerdictBadge');
    await page.waitForFunction(() => document.querySelector('#engVerdictBadge').textContent === '全部测试与哈希核验通过', undefined, { timeout: 35000 });
    assert.equal(await verdict.isVisible(), true);
    assert.match(await page.locator('#engPhaseList').textContent(), /原始失败/);
    assert.match(await page.locator('#engPhaseList').textContent(), /独立公开测试/);
    const runResponse = await context.request.get(base + '/api/jobs/' + id);
    assert(runResponse.ok());
    const run = await runResponse.json();
    assert.equal(run.status, 'succeeded');
    assert.equal(run.model_calls, 0);
    assert(run.results.baseline.failed > 0);
    const link = page.getByRole('link', { name: /下载/ }).and(page.locator('#engDownloadZipBtn'));
    const [delivery] = await Promise.all([page.waitForEvent('download'), link.click()]);
    assert.equal(await delivery.failure(), null);
    assert.match(delivery.suggestedFilename(), /^aios_delivery_[0-9a-f]+\.zip$/);
    const zipFile = path.join(tmp, 'delivery.zip');
    const unpacked = path.join(tmp, 'verified');
    await delivery.saveAs(zipFile);
    const rawZip = await fs.readFile(zipFile);
    const digest = createHash('sha256').update(rawZip).digest('hex');
    assert.equal(digest, run.engineering.artifact.zip_sha256);
    execFileSync(python, ['-B', '-m', 'zipfile', '-e', zipFile, unpacked], { encoding: 'utf8', timeout: 12000 });
    assert.deepEqual(await fs.readdir(path.join(unpacked, 'tests')), ['test_public.py']);
    const check = execFileSync(python, [
      '-B', '-c', "import subprocess,sys; result=subprocess.run([sys.executable,'-B','-m','unittest','discover','-s','tests','-v'],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True); print(result.stdout); sys.exit(result.returncode)",
    ], {
      cwd: unpacked,
      env: {...process.env, PYTHONPATH: path.join(unpacked, 'src')},
      encoding: 'utf8',
      timeout: 12000,
    });
    assert.match(check, /Ran 3 tests/);
    assert.deepEqual(errors, []);
    const result = {
      status: 'passed', browser: browser.version(), id, zip_sha256: digest,
      baseline_failures: run.results.baseline.failed, public_passed: 3,
      heldout_passed: run.results.heldout.passed, workers: run.agent_telemetry,
    };
    if (process.env.AIOS_BROWSER_OUT) {
      const output = process.env.AIOS_BROWSER_OUT;
      await fs.mkdir(output, {recursive: true});
      await page.screenshot({path: path.join(output, 'aiosd-engineering.png'), fullPage: true});
      await fs.writeFile(path.join(output, 'aiosd-engineering-browser-report.json'), JSON.stringify(result, null, 2) + '\n');
    }
    console.log(JSON.stringify(result));
  } finally {
    await browser.close();
    const resolved = await fs.realpath(tmp);
    assert.equal(path.dirname(resolved), tempRoot);
    assert.match(path.basename(resolved), /^aios-engineering-browser-/);
    await fs.rm(resolved, { recursive: true, force: true });
  }
}

run().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
