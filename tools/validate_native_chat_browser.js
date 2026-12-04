// Browser-driven acceptance for a standalone aiosd running the offline Rust model.
// AIOS_BROWSER_BASE must point to the local daemon or a loopback port forward.
const assert = require('node:assert/strict');
const path = require('node:path');
const fs = require('node:fs/promises');
const { chromium } = require('playwright');

const base = process.env.AIOS_BROWSER_BASE;
const origin = new URL(base);
assert(origin.protocol === 'http:' && origin.hostname === '127.0.0.1' && origin.port && origin.origin === base);
const executablePath = process.env.AIOS_EDGE_BIN;
const output = process.env.AIOS_BROWSER_OUT;
const longPrompt = (prefix, words) => Array.from({length: words}, (_, i) => prefix + i).join(' ');

async function run() {
  const browser = await chromium.launch({executablePath, headless: true});
  try {
    const context = await browser.newContext();
    await context.route('**/*', route => {
      return route.request().url().startsWith(base + '/') ? route.continue() : route.abort();
    });
    const page = await context.newPage();
    const pageErrors = [];
    page.on('pageerror', err => pageErrors.push(err.message));
    const status = page.locator('#chatForm [role=status]');
    const answer = () => page.locator('#messagesBox article:last-child > div');
    const stop = page.locator('#stopChatBtn');
    const send = async prompt => {
      await page.locator('#chatPrompt').fill(prompt);
      const [req] = await Promise.all([
        page.waitForRequest(request => request.url() === base + '/api/chat/turns'),
        page.locator('#sendChatBtn').click(),
      ]);
      return req.postDataJSON();
    };
    const waitForText = async (locator, expected) => {
      await locator.getByText(expected, {exact: true}).waitFor();
    };
    const waitForLogicalStatus = async text => {
      await page.waitForFunction(s => document.querySelector('#chatForm [role=status]').textContent === s, text);
    };

    const initialPage = await page.goto(base + '/');
    assert(initialPage.ok(), 'chat page returned HTTP ' + initialPage.status());
    await page.getByRole('button', {name: '发送', exact: true}).waitFor();
    await waitForText(page.locator('.topbar-controls'), 'mock-aios-core');
    assert.equal(await page.locator('#useAmemToggle').isVisible(), false);
    assert.equal(await stop.isVisible(), false);
    await page.evaluate(() => {
      window.__aiosBrowserUpdates = [];
      new MutationObserver(() => {
        const panel = document.querySelector('#messagesBox article:last-child > div');
        if (panel) window.__aiosBrowserUpdates.push(panel.textContent);
      }).observe(document.getElementById('messagesBox'), {subtree: true, childList: true, characterData: true});
    });
    const prompt = '浏览器首次发起聊天 stream one two three four five six seven eight END_OF_BROWSER_STREAM';
    const first = await send(prompt);
    await waitForLogicalStatus('回答完成');
    const final = await answer().textContent();
    assert(final.includes(prompt));
    const progressive = await page.evaluate(() => [...new Set(window.__aiosBrowserUpdates
      .filter(text => text.includes('Processed:') && !text.includes('END_OF_BROWSER_STREAM')))]);
    assert(progressive.length >= 2, 'expected at least two distinct partial model answers in the DOM');
    assert.equal(await stop.isVisible(), false);

    const second = await send(longPrompt('cancel-', 80));
    await stop.waitFor({state: 'visible'});
    const [cancelRequest] = await Promise.all([
      page.waitForRequest(request => request.url() === base + '/api/chat/cancel'),
      stop.click(),
    ]);
    assert.deepEqual(cancelRequest.postDataJSON(), {conversation_id: second.conversation_id, request_id: second.request_id});
    await waitForLogicalStatus('已停止生成');
    assert(!(await answer().textContent()).includes('cancel-79'));
    await page.reload();
    await page.getByText('Agent Runtime · 已停止生成', {exact: true}).waitFor();
    assert(await page.getByText(final, {exact: true}).count() >= 1);

    const third = await send(longPrompt('detach-', 80));
    assert.equal(third.conversation_id, first.conversation_id);
    await stop.waitFor({state: 'visible'});
    await page.goto('about:blank');
    const historyUrl = base + '/api/chat/conversations/' + first.conversation_id;
    let detached;
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const response = await context.request.get(historyUrl);
      assert(response.ok());
      const history = await response.json();
      detached = history.turns.find(t => t.request_id === third.request_id);
      if (detached?.status === 'interrupted') break;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    assert.equal(detached?.status, 'interrupted');
    await page.goto(base + '/');
    await page.getByText('Agent Runtime · 会话已中断', {exact: true}).waitFor();

    const checks = ['browser send', 'multiple DOM updates before completion', 'manual stop', 'reload history', 'browser navigation disconnect'];
    if (process.env.AIOS_BROWSER_CHECK_TIMEOUT === '1') {
      await send(longPrompt('timeout-', 140));
      await waitForLogicalStatus('模型响应超时');
      await send('timeout recovery END_RECOVERY');
      await waitForLogicalStatus('回答完成');
      assert((await answer().textContent()).includes('END_RECOVERY'));
      checks.push('model timeout', 'successful turn after timeout');
    }
    assert.deepEqual(pageErrors, []);
    const report = {status: 'pass', browser: browser.version(), progressiveUpdates: progressive.length, checks, pageErrors};
    if (output) {
      await fs.mkdir(output, {recursive: true});
      await page.screenshot({path: path.join(output, 'aiosd-chat.png'), fullPage: true});
      await fs.writeFile(path.join(output, 'aiosd-browser-report.json'), JSON.stringify(report, null, 2) + '\n');
    }
    console.log(JSON.stringify(report));
  } finally {
    await browser.close();
  }
}

run().catch(err => {
  console.error(err);
  process.exitCode = 1;
});
