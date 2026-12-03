"""Run the workbench flow with an installed Python Playwright and Chromium."""
from pathlib import Path
from tempfile import TemporaryDirectory
import zipfile

from playwright.sync_api import expect, sync_playwright
from runtime_support import rust_server, verify_download


with TemporaryDirectory() as directory, rust_server(directory) as address, sync_playwright() as tools:
    browser = tools.chromium.launch(headless=True, args=['--no-sandbox'])
    page = browser.new_page()
    page.goto(address, wait_until='domcontentloaded')

    # The existing links and the default routes serve the same pages.
    chat_html = page.request.get(address + '/').body()
    console_html = page.request.get(address + '/console/').body()
    for path in ('/legacy', '/legacy/'):
        assert page.request.get(address + path).body() == chat_html
    for path in ('/console', '/legacy/console', '/legacy/console/'):
        assert page.request.get(address + path).body() == console_html
    assert page.request.get(address + '/static/vendor/katex/katex.min.css').ok
    assert page.request.get(address + '/static/missing.js').status == 404

    page.get_by_role('link', name='模型设置', exact=True).click()
    page.wait_for_url(address + '/console/?view=models')
    expect(page.get_by_role('heading', name='模型设置', exact=True)).to_be_visible()
    page.route('**/api/chat/status', lambda route: route.fulfill(
        status=503, content_type='application/json', body='{"error":"模型服务暂不可用"}',
    ))
    page.get_by_role('link', name='对话', exact=True).click()
    page.wait_for_url(address + '/')
    expect(page.locator('#chatModelBadge')).to_have_text('模型服务暂不可用')

    page.locator('#chatMode').select_option('lsfs')
    page.locator('#chatAttachment').set_input_files({
        'name': 'notes.txt', 'mimeType': 'text/plain', 'buffer': '附件内容'.encode(),
    })
    expect(page.locator('#chatFeedback')).to_have_text('已上传 1 个附件')
    prompt = page.locator('#chatPrompt')
    send = page.locator('#sendChatBtn')
    messages = page.locator('#messagesBox')
    prompt.fill('write notes.txt with "workspace fixture"')
    send.click()
    messages.get_by_text('Written', exact=False).wait_for()
    prompt.fill('read notes.txt')
    send.click()
    messages.locator('article').last.get_by_text('workspace fixture').wait_for()
    conversation = page.locator('#convList .active').get_attribute('data-conversation')
    assert conversation
    page.reload(wait_until='domcontentloaded')
    page.locator(f'#convList [data-conversation="{conversation}"]').click()
    messages.locator('article').last.get_by_text('workspace fixture').wait_for()
    page.unroute('**/api/chat/status')

    page.route('**/api/chat/turns', lambda route: route.fulfill(
        status=200, content_type='text/event-stream',
        body='event: delta\ndata: {"text":"部分回答"}\n\n',
    ))
    page.locator('#newChatBtn').click()
    page.locator('#chatMode').select_option('lsfs')
    prompt.fill('保留尚未确认的输入')
    send.click()
    messages.get_by_text('连接已中断，未收到完成确认。请核对历史记录。').wait_for()
    expect(prompt).to_have_value('保留尚未确认的输入')
    page.unroute('**/api/chat/turns')

    page.get_by_role('link', name='工作台', exact=True).click()
    page.wait_for_url(address + '/console/')
    page.locator('#connBadge[data-state="online"]').wait_for()
    page.locator('#preset').select_option('document')
    page.locator('#taskPrompt').fill('one two three')
    page.locator('#workflowDeadline').fill('3000')
    page.locator('#submitJobBtn').click()
    page.locator('#selectedJobStatus[data-status="succeeded"]').wait_for()
    expect(page.locator('#selectedJobMeta')).to_contain_text('已达成')
    page.locator('#workflowDetails summary').first.click()
    row = page.locator('#dagTaskTableWrap tr').filter(
        has=page.get_by_role('cell', name='stats', exact=True),
    )
    expect(row.get_by_text('succeeded', exact=True)).to_be_visible()

    kernel_menu = page.locator('#kernelNav summary')
    kernel_menu.click()
    page.get_by_role('button', name='系统指标与调用').click()
    syscall = page.locator('#syscallTableBody tr').filter(has_text='-stats')
    expect(syscall.get_by_role('cell', name='tool', exact=True)).to_be_visible()
    kernel_menu.click()
    page.get_by_role('button', name='Agent 控制').click()
    agent = page.locator('#agentCardsGrid .info-card').filter(has_text='chat-').first
    agent.get_by_role('button', name='暂停准入').click()
    expect(agent.locator('.tag')).to_have_text('paused')
    agent.get_by_role('button', name='恢复').click()
    expect(agent.locator('.tag')).to_have_text('ready')

    kernel_menu.click()
    page.get_by_role('button', name='记忆与知识库').click()
    page.locator('#kbTitle').fill('调度说明')
    page.locator('#kbBody').fill('资源调度需要验证限制。')
    page.locator('#kbForm button[type=submit]').click()
    knowledge = page.locator('#kbListWrap')
    knowledge.get_by_text('调度说明').wait_for()
    page.locator('#kbSearchInput').fill('资源调度')
    knowledge.get_by_text('资源调度需要验证限制。').wait_for()

    page.goto(address + '/console/?preset=engineering&demo=recovery', wait_until='domcontentloaded')
    page.locator('#connBadge[data-state="online"]').wait_for()
    page.locator('#submitJobBtn').click()
    resume = page.locator('#resumeJobBtn')
    resume.wait_for(timeout=30000)
    resume.click()
    download_link = page.locator('#engDownloadZipBtn')
    download_link.wait_for(timeout=30000)
    with page.expect_download() as download:
        download_link.click()
    archive = Path(directory) / 'recovered.zip'
    download.value.save_as(archive)
    with zipfile.ZipFile(archive) as zipped:
        names = zipped.namelist()
        assert 'tests/test_public.py' in names and 'src/pointer_codec.py' in names
        sums = zipped.read('SHA256SUMS.txt').decode()
        source_hash = next(line.split('  ')[0] for line in sums.splitlines() if line.endswith('__SOURCE_TREE_SHA256__'))
    verified = verify_download(archive.read_bytes(), source_hash, multi_file=True)
    assert verified['resumed'] is True
    assert verified['model_calls_during_resume'] == 0
    browser.close()
print('Workbench routes, chat, knowledge, workflows and verified resume/download passed')
