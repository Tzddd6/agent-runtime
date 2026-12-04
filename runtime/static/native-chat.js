(() => {
  let conversation = 'conv_' + crypto.randomUUID().replaceAll('-', '');
  let attachments = [];
  let turn = null;
  let navigation = 0;
  const historyKey = 'aios-native-conversation';
  const statusLabels = {
    succeeded: '回答完成',
    completed_with_failures: '已完成，部分任务失败',
    running: '正在生成',
    cancelling: '正在取消',
    cancelled: '已停止生成',
    timed_out: '模型响应超时',
    interrupted: '会话已中断',
    failed: '请求未完成',
  };
  const box = document.getElementById('messagesBox');
  function card(role, text = '') {
    const article = document.createElement('article');
    article.className = 'panel';
    const label = document.createElement('strong');
    label.textContent = role;
    const content = document.createElement('div');
    article.append(label, content);
    box.append(article);
    update(content, text);
    return content;
  }
  function update(node, text) {
    node.replaceChildren();
    if (window.renderMarkdown) window.renderMarkdown(node, text);
    else node.textContent = text;
  }
  async function status() {
    const response = await fetch('/api/chat/status');
    if (!response.ok) throw new Error('无法读取服务状态');
    return response.json();
  }
  async function readConversation(id) {
    const pending = ++navigation;
    const response = await fetch('/api/chat/conversations/' + encodeURIComponent(id));
    if (!response.ok) throw new Error('会话读取失败');
    const chat = await response.json();
    if (pending !== navigation || turn) return;
    conversation = chat.id;
    sessionStorage.setItem(historyKey, conversation);
    attachments = [];
    box.replaceChildren();
    document.getElementById('currConvLabel').textContent = chat.title || conversation;
    for (const item of chat.turns) {
      card('你', item.prompt);
      const label = statusLabels[item.status] || item.status;
      card('Agent Runtime · ' + label, item.answer || item.error || label);
    }
  }
  async function refreshConversations(restore = false) {
    const response = await fetch('/api/chat/conversations');
    if (!response.ok) throw new Error('无法读取会话记录');
    const data = await response.json();
    const list = document.getElementById('convList');
    list.replaceChildren();
    for (const entry of data.conversations) {
      const button = document.createElement('button');
      button.className = 'nav-item';
      button.textContent = entry.title;
      button.onclick = async () => {
        if (turn) return;
        try {
          await readConversation(entry.id);
        } catch (error) { card('错误', error.message); }
      };
      list.append(button);
    }
    const previous = restore && sessionStorage.getItem(historyKey);
    if (previous && data.conversations.some(entry => entry.id === previous)) {
      await readConversation(previous);
    }
  }
  document.addEventListener('DOMContentLoaded', async () => {
    const form = document.getElementById('chatForm');
    const button = document.getElementById('sendChatBtn');
    const mode = document.getElementById('chatMode');
    const promptInput = document.getElementById('chatPrompt');
    const memoryToggle = document.getElementById('useAmemToggle');
    const newChat = document.getElementById('newChatBtn');
    const notice = document.createElement('p');
    notice.setAttribute('role', 'status');
    const stop = document.createElement('button');
    stop.id = 'stopChatBtn';
    stop.className = 'btn';
    stop.type = 'button';
    stop.textContent = '停止生成';
    stop.style.display = 'none';
    const actions = document.createElement('div');
    actions.style.cssText = 'display:flex;align-items:center;gap:8px';
    button.before(actions);
    actions.append(stop, button);
    const upload = document.createElement('input');
    upload.type = 'file'; upload.multiple = true;
    upload.accept = '.png,.jpg,.jpeg,.webp,.bmp,.pdf,.docx,.txt,.md,.py,.csv,.json';
    upload.setAttribute('aria-label', '上传图片、PDF、Word 或文本');
    form.prepend(upload, notice);
    button.disabled = true;
    upload.disabled = true;
    let standalone = false;
    function applyCapabilities(state) {
      standalone = state.native_chat === true;
      document.getElementById('chatModelBadge').textContent = state.model || '未选择模型';
      document.getElementById('sideKbCount').textContent = String(state.knowledge?.documents ?? 0);
      document.getElementById('sideAmemCount').textContent = String(state.amem_count ?? 0);
      if (!standalone) return;
      const modes = state.modes || ['auto'];
      for (const option of mode.options) option.disabled = !modes.includes(option.value);
      mode.options[0].textContent = '自动路由';
      if (modes.includes('llm') && ![...mode.options].some(option => option.value === 'llm')) {
        mode.add(new Option('直接对话', 'llm'));
      }
      if (!modes.includes(mode.value)) mode.value = 'auto';
      for (const preset of document.querySelectorAll('#quickPrompts [data-mode]')) {
        if (!modes.includes(preset.dataset.mode)) preset.remove();
      }
      document.getElementById('quickPrompts').style.display = 'none';
      const header = document.querySelector('.editorial-header');
      header.querySelector('h1').textContent = '对话';
      header.querySelector('p').textContent = '浏览器直接连接 aiosd。已保存的对话可从左侧打开。';
      header.querySelector('.tag').textContent = '独立运行';
      header.querySelector('.kicker').textContent = 'AIOSD';
      form.querySelector('.hint').textContent = '可停止正在生成的回答。';
      newChat.textContent = '＋ 新建对话';
      button.textContent = '发送';
      promptInput.placeholder = '输入你的问题…';
      memoryToggle.checked = false;
      memoryToggle.closest('label').style.display = 'none';
      upload.hidden = true;
    }

    stop.onclick = async () => {
      const current = turn;
      if (!current?.csrf) return;
      stop.disabled = true;
      notice.textContent = '正在取消…';
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 3000);
      try {
        const response = await fetch('/api/chat/cancel', {
          method:'POST', headers:{'Content-Type':'application/json', 'X-AgentRT-CSRF':current.csrf},
          body:JSON.stringify({conversation_id:current.conversation, request_id:current.id}),
          signal:controller.signal,
        });
        if (!response.ok && ![404, 409].includes(response.status)) throw new Error('取消未获确认');
      } catch {
        if (turn === current) {
          current.controller.abort();
          notice.textContent = '连接已关闭，请从历史记录核对运行状态。';
        }
      } finally {
        clearTimeout(timer);
      }
    };
    window.addEventListener('pagehide', () => turn?.controller.abort());
    upload.onchange = async () => {
      upload.disabled = true; button.disabled = true;
      try {
        const files = [...upload.files];
        if (files.length > 4 || files.some(file => file.size > 8 * 1024 * 1024)) throw new Error('最多 4 个文件，单文件最多 8 MiB');
        const {csrf} = await status();
        const uploaded = [];
        for (const file of files) {
          const encoded = await new Promise((resolve, reject) => {
            const reader = new FileReader(); reader.onerror = reject;
            reader.onload = () => resolve(reader.result.split(',')[1]); reader.readAsDataURL(file);
          });
          const response = await fetch('/api/attachments', {method:'POST', headers:{'Content-Type':'application/json', 'X-AgentRT-CSRF':csrf},
            body:JSON.stringify({conversation_id:conversation, name:file.name, data:encoded})});
          const result = await response.json();
          if (!response.ok) throw new Error(result.error);
          uploaded.push(result.id);
        }
        attachments = uploaded;
        notice.textContent = '已上传 ' + attachments.length + ' 个附件';
      } catch (error) { attachments = []; notice.textContent = error.message; }
      finally { upload.disabled = standalone; button.disabled = false; }
    };
    for (const prompt of document.querySelectorAll('#quickPrompts [data-prompt]')) {
      prompt.onclick = () => {
        document.getElementById('chatPrompt').value = prompt.dataset.prompt;
        document.getElementById('chatMode').value = prompt.dataset.mode || 'auto';
        form.requestSubmit();
      };
    }
    newChat.onclick = () => {
      if (turn) return;
      navigation += 1;
      conversation = 'conv_' + crypto.randomUUID().replaceAll('-', '');
      sessionStorage.removeItem(historyKey);
      document.getElementById('currConvLabel').textContent = '新建会话';
      attachments = []; box.replaceChildren(); notice.textContent = ''; upload.value = '';
    };
    form.addEventListener('submit', async event => {
      event.preventDefault();
      if (button.disabled) return;
      const prompt = promptInput.value.trim();
      if (!prompt) return;
      navigation += 1;
      const current = {conversation, id:'req_' + crypto.randomUUID().replaceAll('-', ''), controller:new AbortController()};
      turn = current;
      sessionStorage.setItem(historyKey, current.conversation);
      button.disabled = true; upload.disabled = true; newChat.disabled = true; promptInput.disabled = true;
      notice.textContent = '正在生成…';
      card('你', prompt);
      const answer = card('Agent Runtime', '正在执行…');
      let renderFrame;
      let latestText = '';
      let latestSequence = 0;
      try {
        const state = await status();
        current.csrf = state.csrf;
        const response = await fetch('/api/chat/turns', {method:'POST', headers:{'Content-Type':'application/json', 'X-AgentRT-CSRF':state.csrf},
          body:JSON.stringify({conversation_id:current.conversation, request_id:current.id, prompt,
            mode:mode.value, use_memory:memoryToggle.checked, use_knowledge:document.getElementById('useKnowledgeToggle').checked,
            attachments, stream:true, stream_format:'delta-v1'}), signal:current.controller.signal});
        if (!response.ok) throw new Error((await response.json()).error);
        const reader = response.body.getReader(), decoder = new TextDecoder();
        let buffer = '', completed = false, rejection;
        while (true) {
          const {value, done} = await reader.read();
          buffer += done ? decoder.decode() : decoder.decode(value, {stream:true});
          let end;
          while ((end = buffer.indexOf('\n\n')) >= 0) {
            const frame = buffer.slice(0, end); buffer = buffer.slice(end + 2);
            const kind = frame.split('\n').find(line => line.startsWith('event: '))?.slice(7);
            const dataLine = frame.split('\n').find(line => line.startsWith('data: '));
            if (!dataLine) continue;
            const data = JSON.parse(dataLine.slice(6));
            if (kind === 'started' && state.cancel === true &&
                data.conversation_id === current.conversation && data.request_id === current.id) {
              stop.style.display = '';
              stop.disabled = false;
            }
            if (kind === 'rejected') rejection = data.error;
            if (kind === 'delta') {
              if (typeof data.append === 'string') {
                if (data.base_seq !== latestSequence) continue;
                latestText += data.append;
              } else {
                latestText = data.text || data.delta || '';
              }
              if (Number.isSafeInteger(data.seq)) latestSequence = data.seq;
              if (renderFrame === undefined) {
                renderFrame = requestAnimationFrame(() => {
                  renderFrame = undefined;
                  update(answer, latestText);
                });
              }
            }
            if (kind === 'complete') {
              cancelAnimationFrame(renderFrame);
              renderFrame = undefined;
              stop.style.display = 'none';
              const label = statusLabels[data.status] || data.status || '已收到结果';
              update(answer, data.answer || data.error || label);
              notice.textContent = label;
              completed = true;
            }
            if (kind === 'failed') throw new Error(rejection || data.error);
          }
          if (done) break;
        }
        if (!completed) throw new Error('连接已中断，未收到完成确认。请核对历史记录。');
        promptInput.value = ''; attachments = []; upload.value = '';
        try { await refreshConversations(); }
        catch { notice.textContent += '。暂时无法刷新历史记录。'; }
      } catch (error) {
        cancelAnimationFrame(renderFrame);
        const message = error.name === 'AbortError'
          ? '连接已关闭，请从历史记录核对运行状态。' : error.message;
        notice.textContent = message;
        update(answer, message);
      } finally {
        turn = null;
        stop.style.display = 'none';
        button.disabled = false; upload.disabled = standalone; newChat.disabled = false; promptInput.disabled = false;
      }
    });
    try {
      applyCapabilities(await status());
      await refreshConversations(true);
    }
    catch (error) { notice.textContent = error.message; }
    finally { button.disabled = false; upload.disabled = standalone; }
  });
})();
