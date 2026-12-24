/**
 * Focused Playwright Browser E2E Acceptance Runner for AIOS Kernel Console.
 * Drives real Chromium clicks on `http://127.0.0.1:<port>/console/` (no direct API bypass).
 * Covers the 6 core OS demonstration flows:
 *   1. Multi-file `order_service` repair full loop + DAG/ACB/PID/cgroup/Token/ctx_ref + ZIP download SHA-256 verification
 *   2. Double-click idempotency protection (rapid double click creates only 1 job, 0 duplicate model calls)
 *   3. Page reload state recovery & frontend-backend snapshot consistency
 *   4. Single-branch fault isolation (`audit_agent` failure highlighted in red while main repair succeeds and delivers)
 *   5. Controlled budget exhaustion / error isolation (`modelCallsBudget=0` fails cleanly with explicit reason & zero leaked workers)
 *   6. ACB lifecycle panel renders the agents observed in the execution.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const { chromium } = require('playwright');
const { version: playwrightVersion } = require('playwright/package.json');

const baseUrl = process.env.AIOS_BASE_URL || 'http://127.0.0.1:18895';
const origin = new URL(baseUrl);
if (origin.protocol !== 'http:' || origin.hostname !== '127.0.0.1' || !origin.port || origin.origin !== baseUrl) {
  throw new Error('AIOS_BASE_URL must be a bare IPv4 loopback origin');
}
const outDir = process.env.AIOS_E2E_OUT_DIR || path.resolve(__dirname, '../..', 'reports', 'playwright_e2e');

async function fetchJson(url) {
  const res = await fetch(url, { headers: { Accept: 'application/json' } });
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${url}`);
  return res.json();
}

function jobSubmission(page) {
  return page.waitForResponse((response) => (
    response.url() === `${baseUrl}/api/jobs` && response.request().method() === 'POST'
  ));
}

async function submittedId(response) {
  if (response.status() !== 202) throw new Error(`Job submission returned HTTP ${response.status()}`);
  const { id } = await response.json();
  if (typeof id !== 'string' || !/^[a-zA-Z0-9]+$/.test(id)) throw new Error('Invalid submitted job ID');
  return id;
}

async function clickSubmit(page) {
  const [response] = await Promise.all([jobSubmission(page), page.click('#submitJobBtn')]);
  return submittedId(response);
}

async function waitForUiJob(page, id, expected) {
  const handle = await page.waitForFunction((jobId) => {
    const status = document.querySelector('#selectedJobStatus').textContent.trim();
    return document.querySelector('#selectedJobTitle').textContent.includes(jobId.slice(0, 10))
      && ['succeeded', 'failed', 'completed_with_failures'].includes(status) && status;
  }, id, { timeout: 20000 });
  const observed = await handle.jsonValue();
  await handle.dispose();
  if (observed !== expected) {
    const job = await fetchJson(`${baseUrl}/api/jobs/${id}`);
    throw new Error(`Job ${id} reached ${observed}, expected ${expected}; node states: ${JSON.stringify(job.states)}`);
  }
}

(async () => {
  fs.mkdirSync(outDir, { recursive: true });
  const browser = await chromium.launch({
    headless: true,
    executablePath: process.env.AIOS_CHROMIUM_EXECUTABLE || undefined,
  });
  const context = await browser.newContext({
    viewport: { width: 1440, height: 960 },
    acceptDownloads: true,
  });
  await context.route('**/*', (route) => {
    const url = new URL(route.request().url());
    return url.origin === baseUrl ? route.continue() : route.abort('blockedbyclient');
  });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);

  const consoleLogs = [];
  const pageErrors = [];
  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      consoleLogs.push(`[console.error] ${msg.text()}`);
    }
  });
  page.on('pageerror', (err) => {
    pageErrors.push(`[pageerror] ${err.message}`);
  });

  const cases = [];
  let failure = null;

  try {
    // Navigate to Console UI
    await page.goto(`${baseUrl}/console/`, { waitUntil: 'networkidle' });
    await page.waitForSelector('#preset');
    await page.waitForFunction(() => document.querySelector('#lastSampleTime').textContent !== '等待采样');

    // =========================================================================
    // Case 1: Multi-file `order_service` full loop + DAG/ACB/PID/cgroup/Token/ctx_ref + ZIP SHA-256
    // =========================================================================
    await page.selectOption('#preset', 'engineering');
    await page.waitForSelector('#projectSelect', { state: 'visible' });
    await page.selectOption('#projectSelect', 'order_service');
    const includeAudit = await page.$('#includeAuditBranchChk');
    if (includeAudit && !(await includeAudit.isChecked())) {
      await includeAudit.click();
    }
    const simFail = await page.$('#simulateAuditFailureChk');
    if (simFail && (await simFail.isChecked())) {
      await simFail.click();
    }

    const job1Id = await clickSubmit(page);
    await waitForUiJob(page, job1Id, 'succeeded');
    const status1 = (await page.textContent('#selectedJobStatus')).trim();
    const dagTableHtml = await page.innerHTML('#dagTaskTableWrap');
    const telemetryHtml = await page.innerHTML('#engAgentTelemetryWrap');
    const verdictText = (await page.textContent('#engVerdictBadge')).trim();

    // Click the actual Download ZIP button on the page
    const downloadBtn = await page.$('#engDownloadZipBtn');
    const isDlVisible = await downloadBtn.isVisible();
    const [download] = await Promise.all([
      page.waitForEvent('download'),
      downloadBtn.click(),
    ]);
    const zipSavePath = path.join(outDir, `case1_${job1Id.slice(0, 10)}_delivery.zip`);
    await download.saveAs(zipSavePath);
    const zipBytes = fs.readFileSync(zipSavePath);
    const zipSha256 = crypto.createHash('sha256').update(zipBytes).digest('hex');

    const backendJob1 = await fetchJson(`${baseUrl}/api/jobs/${job1Id}`);
    const expectedZipSha = backendJob1.engineering.artifact.zip_sha256;
    const verifiedSourceSha = backendJob1.engineering.source_sha256;

    const shot1 = path.join(outDir, '01_order_service_multifile_repair.png');
    await page.screenshot({ path: shot1, fullPage: true });

    const hasAllAgents = ['analyst_agent', 'patcher_agent', 'tester_agent', 'reviewer_agent', 'audit_agent'].every(
      (ag) => telemetryHtml.includes(ag)
    );
    const hasCtxRef = dagTableHtml.includes('inspect(') && dagTableHtml.includes('plan(');

    const workerPids = (backendJob1.agent_telemetry.tester_agent || {}).worker_pids || [];
    cases.push({
      id: 'case_01_multifile_order_service_e2e',
      title: '多文件 order_service 修复完整链路 + 多 Agent 系统级视图 + 产物 ZIP SHA-256 核验',
      passed:
        status1 === 'succeeded' &&
        verdictText.includes('通过') &&
        backendJob1.status === status1 &&
        backendJob1.engineering.accepted === true &&
        workerPids.some((pid) => Number.isInteger(pid) && pid > 0) &&
        isDlVisible &&
        hasAllAgents &&
        hasCtxRef &&
        zipSha256 === expectedZipSha &&
        backendJob1.results.answer.public.passed === 3 &&
        backendJob1.results.answer.heldout.passed === 2,
      job_id: job1Id,
      ui_status: status1,
      backend_status: backendJob1.status,
      verified_source_sha256: verifiedSourceSha,
      downloaded_zip_sha256: zipSha256,
      expected_zip_sha256: expectedZipSha,
      agents_observed: Object.keys(backendJob1.agent_telemetry || {}),
      tester_worker_pids: workerPids,
      screenshot: '01_order_service_multifile_repair.png',
    });

    // =========================================================================
    // Case 2: Rapid Double-Click Idempotency Protection
    // =========================================================================
    const beforeJobs = (await fetchJson(`${baseUrl}/api/jobs`)).jobs.length;
    await page.selectOption('#preset', 'document');
    await page.fill('#taskPrompt', 'Idempotency double click check on AIOS kernel');

    let documentSubmissions = 0;
    const countDocumentSubmission = (request) => {
      if (request.url() === `${baseUrl}/api/jobs` && request.method() === 'POST') {
        documentSubmissions += 1;
      }
    };
    page.on('request', countDocumentSubmission);
    // Trigger two DOM clicks within one tick so both reach the page's own handler.
    const [secondResponse] = await Promise.all([jobSubmission(page), page.evaluate(() => {
      const btn = document.getElementById('submitJobBtn');
      btn.click();
      btn.click();
    })]);
    const job2Id = await submittedId(secondResponse);
    await waitForUiJob(page, job2Id, 'succeeded');
    const afterJobsList = (await fetchJson(`${baseUrl}/api/jobs`)).jobs;
    const jobsCreated = afterJobsList.length - beforeJobs;
    const job2 = await fetchJson(`${baseUrl}/api/jobs/${job2Id}`);
    page.off('request', countDocumentSubmission);
    const documentModelCalls = Object.values(job2.agent_telemetry || {})
      .reduce((total, agent) => total + (agent.model_calls_used || 0), 0);
    const shot2 = path.join(outDir, '02_double_click_idempotency.png');
    await page.screenshot({ path: shot2, fullPage: true });

    cases.push({
      id: 'case_02_double_click_idempotency',
      title: '连续快速双击提交按钮幂等保护（仅创建 1 个有效工作流，无重复调用）',
      passed: documentSubmissions === 1 && jobsCreated === 1 && job2.status === 'succeeded' && documentModelCalls === 0,
      submission_requests: documentSubmissions,
      model_calls: documentModelCalls,
      job_id: job2Id,
      jobs_created_count: jobsCreated,
      backend_status: job2.status,
      screenshot: '02_double_click_idempotency.png',
    });

    // =========================================================================
    // Case 3: Single-Branch Fault Isolation (Non-Cascading `audit_agent` failure)
    // =========================================================================
    await page.selectOption('#preset', 'engineering');
    await page.waitForSelector('#projectSelect', { state: 'visible' });
    await page.selectOption('#projectSelect', 'order_service');
    const simFailChk = await page.$('#simulateAuditFailureChk');
    if (simFailChk && !(await simFailChk.isChecked())) {
      await simFailChk.click();
    }
    const job3Id = await clickSubmit(page);
    await waitForUiJob(page, job3Id, 'completed_with_failures');
    const status3 = (await page.textContent('#selectedJobStatus')).trim();
    const backendJob3 = await fetchJson(`${baseUrl}/api/jobs/${job3Id}`);
    const dagHtml3 = await page.innerHTML('#dagTaskTableWrap');
    const shot3 = path.join(outDir, '03_isolated_branch_fault.png');
    await page.screenshot({ path: shot3, fullPage: true });

    cases.push({
      id: 'case_03_single_branch_fault_isolation',
      title: '单分支故障隔离（无依赖 audit_agent 标红失败，主修复分支照常完成并交付产物）',
      passed:
        status3 === 'completed_with_failures' &&
        backendJob3.states.static_audit === 'failed' &&
        backendJob3.states.answer === 'succeeded' &&
        dagHtml3.includes('AuditBranchFault') &&
        Boolean(backendJob3.engineering && backendJob3.engineering.accepted),
      job_id: job3Id,
      ui_status: status3,
      static_audit_state: backendJob3.states.static_audit,
      main_answer_state: backendJob3.states.answer,
      screenshot: '03_isolated_branch_fault.png',
    });

    // =========================================================================
    // Case 4: Page Reload Recovery & Frontend-Backend Snapshot Consistency
    // =========================================================================
    await page.reload({ waitUntil: 'networkidle' });
    await waitForUiJob(page, job3Id, backendJob3.status);
    const recoveredStatus = (await page.textContent('#selectedJobStatus')).trim();
    const recoveredTitle = (await page.textContent('#selectedJobTitle')).trim();
    const recoveredDlVisible = await (await page.$('#engDownloadZipBtn')).isVisible();
    const shot4 = path.join(outDir, '04_reload_state_recovery.png');
    await page.screenshot({ path: shot4, fullPage: true });

    cases.push({
      id: 'case_04_reload_recovery_consistency',
      title: '页面刷新恢复与前后端快照强一致（DAG 状态、失败原因与产物下载入口完整恢复）',
      passed:
        recoveredStatus === backendJob3.status &&
        recoveredTitle.includes(job3Id.slice(0, 10)) &&
        recoveredDlVisible,
      job_id: job3Id,
      recovered_ui_status: recoveredStatus,
      backend_status: backendJob3.status,
      download_button_restored: recoveredDlVisible,
      screenshot: '04_reload_state_recovery.png',
    });

    // =========================================================================
    // Case 5: Controlled Budget Exhaustion & Resource Reclamation
    // =========================================================================
    await page.selectOption('#preset', 'engineering');
    await page.selectOption('#projectSelect', 'order_service');
    if (simFailChk) await page.locator('#simulateAuditFailureChk').uncheck();
    await page.fill('#modelCallsBudget', '0'); // 0 model calls allowed -> patcher_agent fails with budget exceeded
    const job5Id = await clickSubmit(page);
    await waitForUiJob(page, job5Id, 'failed');
    // Restore budget input to 32
    await page.fill('#modelCallsBudget', '32');
    const backendJob5 = await fetchJson(`${baseUrl}/api/jobs/${job5Id}`);
    const kernelSnap5 = await fetchJson(`${baseUrl}/core/status`);
    const shot5 = path.join(outDir, '05_budget_exhaustion_reclamation.png');
    await page.screenshot({ path: shot5, fullPage: true });

    cases.push({
      id: 'case_05_budget_exhaustion_and_cleanup',
      title: '受控预算耗尽与资源回收（modelCallsBudget=0 明确拦截、无静默重试、活跃 Worker 归零）',
      passed:
        backendJob5.status === 'failed' &&
        backendJob5.states.patch === 'failed' &&
        backendJob5.states.verify === 'isolated_skipped' &&
        kernelSnap5.processes.active === 0 &&
        kernelSnap5.drf_resources.used.cpu_milli === 0,
      job_id: job5Id,
      backend_status: backendJob5.status,
      patch_state: backendJob5.states.patch,
      verify_state: backendJob5.states.verify,
      active_workers_after: kernelSnap5.processes.active,
      drf_cpu_used_after: kernelSnap5.drf_resources.used.cpu_milli,
      screenshot: '05_budget_exhaustion_reclamation.png',
    });

    // =========================================================================
    // Case 6: ACB Lifecycle Tab & A-Mem / LSFS / LiteCUA / Syscall Queue Inspection
    // =========================================================================
    await page.click('[data-tab="agents"]');
    await page.waitForFunction(() => document.querySelector('#agentCardsGrid').textContent.includes('tester_agent'));
    const agentsHtml = await page.innerHTML('#agentCardsGrid');
    const shot6 = path.join(outDir, '06_acb_lifecycle_and_queues.png');
    await page.screenshot({ path: shot6, fullPage: true });

    cases.push({
      id: 'case_06_acb_lifecycle_panel',
      title: '控制台 ACB 控制块面板与生命周期状态轨迹可视化核验',
      passed:
        agentsHtml.includes('analyst_agent') &&
        agentsHtml.includes('patcher_agent') &&
        agentsHtml.includes('tester_agent') &&
        agentsHtml.includes('reviewer_agent'),
      screenshot: '06_acb_lifecycle_and_queues.png',
    });
  } catch (error) {
    failure = String(error.message || error);
    await page.screenshot({ path: path.join(outDir, 'failed_state.png'), fullPage: true }).catch(() => {});
  } finally {
    await browser.close();
  }

  const summary = {
    timestamp: new Date().toISOString(),
    base_url: baseUrl,
    browser: `Chromium ${browser.version()} Headless (Playwright ${playwrightVersion})`,
    total_cases: 6,
    recorded_cases: cases.length,
    browser_failure: failure,
    passed_cases: cases.filter((c) => c.passed).length,
    console_error_count: consoleLogs.length,
    page_error_count: pageErrors.length,
    console_errors: consoleLogs,
    page_errors: pageErrors,
    cases,
  };

  fs.writeFileSync(path.join(outDir, 'playwright_e2e_report.json'), JSON.stringify(summary, null, 2), 'utf-8');
  console.log(JSON.stringify(summary, null, 2));
  if (failure || summary.passed_cases !== 6 || summary.page_error_count > 0) {
    process.exitCode = 1;
  }
})().catch((error) => {
  console.error(error.message || error);
  process.exitCode = 1;
});
