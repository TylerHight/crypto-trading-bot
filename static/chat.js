const chatForm = document.querySelector('#chat-form');
const chatInput = document.querySelector('#chat-input');
const chatMessages = document.querySelector('#chat-messages');
const chatStatus = document.querySelector('#chat-status');
const chatSend = document.querySelector('#chat-send');
const chatPanel = document.querySelector('#chat-panel');
const chatToggle = document.querySelector('#chat-toggle');
const chatClose = document.querySelector('#chat-close');
const chatResize = document.querySelector('#chat-resize');
const chatDrag = document.querySelector('#chat-drag');
const chatTab = document.querySelector('#chat-tab');
const settingsTab = document.querySelector('#settings-tab');
const promptTab = document.querySelector('#prompt-tab');
const settingsView = document.querySelector('#settings-view');
const promptView = document.querySelector('#prompt-view');
const promptInput = document.querySelector('#prompt-input');
const promptForm = document.querySelector('#prompt-form');
const promptSave = document.querySelector('#prompt-save');
const promptReset = document.querySelector('#prompt-reset');
const promptStatus = document.querySelector('#prompt-status');
let promptLoaded = false;
const keyStatus = document.querySelector('#key-status');
const connectButton = document.querySelector('#chatgpt-connect');
const disconnectButton = document.querySelector('#chatgpt-disconnect');
const modelSelect = document.querySelector('#chat-model');
const settingsMessage = document.querySelector('#settings-message');
const chatHistory = document.querySelector('#chat-history');
const historyBar = document.querySelector('#chat-history-bar');
const newChatButton = document.querySelector('#chat-clear');
let conversation = [];
let chatGeneration = 0;
let conversationId = crypto.randomUUID();

async function historyRequest(body) {
  const response = await fetch('/api/conversations', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Could not load chat history.');
  return data;
}

async function refreshHistory(selected = '') {
  const data = await historyRequest({action: 'list'});
  chatHistory.replaceChildren();
  const empty = document.createElement('option'); empty.value = ''; empty.textContent = 'New conversation'; chatHistory.append(empty);
  data.conversations.forEach(item => { const option = document.createElement('option'); option.value = item.id; option.textContent = item.title; chatHistory.append(option); });
  chatHistory.value = selected;
  return data.conversations;
}

async function loadConversation(id) {
  const generation = ++chatGeneration;
  chatSend.disabled = true;
  try {
    const data = await historyRequest({action: 'load', id});
    if (generation !== chatGeneration) return;
    conversationId = id;
    conversation = data.messages;
    chatMessages.replaceChildren();
    conversation.forEach(message => addChatMessage(message.role, message.content));
  } catch (error) {
    if (generation === chatGeneration) { chatHistory.value = ''; chatStatus.textContent = error.message || 'Could not load chat history.'; }
  } finally { if (generation === chatGeneration) chatSend.disabled = false; }
}

window.addEventListener('open-assistant-conversation', async event => {
  if (typeof event.detail !== 'string') return;
  setChatOpen(true);
  chatTab.click();
  try { await refreshHistory(event.detail); await loadConversation(event.detail); }
  catch { chatStatus.textContent = 'Could not load the automatic review.'; }
});

chatHistory.addEventListener('change', () => {
  if (chatHistory.value) loadConversation(chatHistory.value);
  else newChatButton.click();
});

const initialGeneration = chatGeneration;
refreshHistory().then(items => {
  if (items.length && initialGeneration === chatGeneration) { chatHistory.value = items[0].id; loadConversation(items[0].id); }
}).catch(() => { chatStatus.textContent = 'Could not load saved conversations.'; });

function setChatOpen(open) {
  chatPanel.hidden = !open;
  chatToggle.hidden = open;
  chatToggle.setAttribute('aria-expanded', String(open));
  if (open) { keepPanelVisible(); if (!promptView.hidden) promptTab.focus(); else if (!settingsView.hidden) settingsTab.focus(); else chatInput.focus(); if (!modelSelect.value) refreshConnection().catch(() => { chatStatus.textContent = 'Unable to load models. Check your ChatGPT connection in Settings.'; }); } else { chatToggle.focus(); }
}

async function settingsRequest(action) {
  const response = await fetch('/api/chatgpt', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({action})});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Unable to update settings.');
  return data;
}

async function modelPreferenceRequest(body) {
  const response = await fetch('/api/view-settings', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  if (!response.ok) throw new Error('Could not save model selection.');
  return response.json();
}

modelSelect.addEventListener('change', () => {
  if (modelSelect.value) modelPreferenceRequest({action: 'save_model', model: modelSelect.value}).catch(() => { chatStatus.textContent = 'Could not save your model selection.'; });
});

async function refreshConnection() {
  const data = await settingsRequest('status');
  keyStatus.textContent = data.connected ? `Connected${data.email ? ` as ${data.email}` : ''} · ChatGPT plan enabled` : data.pending ? 'Waiting for ChatGPT authorization…' : data.error || 'Not connected to ChatGPT.';
  connectButton.hidden = data.connected || data.pending;
  disconnectButton.hidden = !data.connected;
  if (data.connected) {
    const current = modelSelect.value;
    const [catalog, preference] = await Promise.all([settingsRequest('models'), modelPreferenceRequest({action: 'get_model'}).catch(() => ({model: ''}))]);
    modelSelect.replaceChildren();
    catalog.models.forEach(model => { const option = document.createElement('option'); option.value = model.id; option.textContent = model.name; modelSelect.append(option); });
    modelSelect.disabled = !catalog.models.length;
    const preferred = current || preference.model;
    if (catalog.models.some(model => model.id === preferred)) modelSelect.value = preferred;
    if (modelSelect.value && modelSelect.value !== preference.model) {
      modelPreferenceRequest({action: 'save_model', model: modelSelect.value}).catch(() => { chatStatus.textContent = 'Could not save your model selection.'; });
    }
    if (!catalog.models.length) { const option = document.createElement('option'); option.value = ''; option.textContent = 'No models available'; modelSelect.append(option); settingsMessage.textContent = 'No models are available for this account.'; }
  } else { modelSelect.replaceChildren(); const option = document.createElement('option'); option.value = ''; option.textContent = 'Connect in Settings to load models'; modelSelect.append(option); modelSelect.disabled = true; }
  return data;
}

function showChatView(view) {
  settingsView.hidden = view !== 'settings';
  promptView.hidden = view !== 'prompt';
  chatMessages.hidden = view !== 'chat';
  chatForm.hidden = view !== 'chat';
  historyBar.hidden = view !== 'chat';
  newChatButton.hidden = view !== 'chat';
  [[chatTab, 'chat'], [promptTab, 'prompt'], [settingsTab, 'settings']].forEach(([tab, name]) => {
    tab.classList.toggle('active', view === name);
    tab.setAttribute('aria-pressed', String(view === name));
  });
  if (view === 'settings') {
    keyStatus.textContent = 'Checking connection settings…';
    settingsMessage.textContent = '';
    refreshConnection().catch(() => { keyStatus.textContent = 'Could not check connection or available models.'; });
  } else if (view === 'prompt') {
    if (!promptLoaded) loadPrompt(); else promptInput.focus();
  } else { chatInput.focus(); }
}

async function promptRequest(action, prompt) {
  const body = action === 'save' ? {action, prompt} : {action};
  const response = await fetch('/api/prompt', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Unable to update the prompt.');
  return data.prompt;
}

async function loadPrompt() {
  try {
    promptInput.value = await promptRequest('get');
    promptLoaded = true;
    promptInput.disabled = promptSave.disabled = promptReset.disabled = false;
    promptStatus.textContent = 'Changes apply after you save.';
  } catch { promptStatus.textContent = 'Could not load the prompt. Reopen this tab to retry.'; }
}

promptInput.addEventListener('input', () => { promptStatus.textContent = 'Unsaved changes.'; });
promptForm.addEventListener('submit', async event => {
  event.preventDefault();
  const submitted = promptInput.value;
  promptSave.disabled = promptReset.disabled = true;
  try {
    await promptRequest('save', submitted);
    promptStatus.textContent = promptInput.value === submitted ? 'Saved. Applies to your next message.' : 'Saved earlier text. You have unsaved changes.';
  } catch { promptStatus.textContent = 'Could not save the prompt. Your changes are still here.'; }
  finally { promptSave.disabled = promptReset.disabled = false; }
});
promptReset.addEventListener('click', async () => {
  promptSave.disabled = promptReset.disabled = promptInput.disabled = true;
  try { promptInput.value = await promptRequest('reset'); promptStatus.textContent = 'Default restored. Applies to your next message.'; }
  catch { promptStatus.textContent = 'Could not restore the default prompt.'; }
  finally { promptSave.disabled = promptReset.disabled = promptInput.disabled = false; }
});

chatTab.addEventListener('click', () => showChatView('chat'));
promptTab.addEventListener('click', () => showChatView('prompt'));
settingsTab.addEventListener('click', () => showChatView('settings'));
connectButton.addEventListener('click', async () => {
  const popup = window.open('about:blank', '_blank');
  connectButton.disabled = true;
  settingsMessage.textContent = 'Complete sign-in and allow plan usage in the opened tab.';
  try {
    const data = await settingsRequest('start');
    if (popup) popup.location = data.url; else window.location.href = data.url;
    for (let i = 0; i < 150; i++) {
      await new Promise(resolve => setTimeout(resolve, 2000));
      const status = await refreshConnection();
      if (!status.pending) { settingsMessage.textContent = status.connected ? 'You’re using your ChatGPT plan. You can manage usage in ChatGPT settings.' : status.error || 'Sign-in was not completed.'; break; }
    }
  } catch (error) { if (popup) popup.close(); settingsMessage.textContent = error.message || 'Could not start sign-in.'; }
  finally { connectButton.disabled = false; }
});
disconnectButton.addEventListener('click', async () => {
  try {
    const data = await settingsRequest('disconnect');
    await refreshConnection();
    settingsMessage.textContent = data.revoked ? 'Disconnected.' : 'Disconnected locally. Remote revocation was not confirmed; remove access in ChatGPT settings.';
  } catch (error) { settingsMessage.textContent = error.message || 'Could not disconnect.'; }
});

chatToggle.addEventListener('click', () => setChatOpen(true));
chatClose.addEventListener('click', () => setChatOpen(false));
chatPanel.addEventListener('keydown', event => { if (event.key === 'Escape') setChatOpen(false); });

function positionPanel(left, top, width, height) {
  chatPanel.style.right = 'auto';
  chatPanel.style.bottom = 'auto';
  chatPanel.style.left = `${Math.max(0, Math.min(left, window.innerWidth - width))}px`;
  chatPanel.style.top = `${Math.max(0, Math.min(top, window.innerHeight - height))}px`;
}

function keepPanelVisible() {
  if (chatPanel.hidden) return;
  const bounds = chatPanel.getBoundingClientRect();
  positionPanel(bounds.left, bounds.top, bounds.width, bounds.height);
}

window.addEventListener('resize', keepPanelVisible);

chatDrag.addEventListener('pointerdown', event => {
  if (event.button !== 0 || event.target.closest('button')) return;
  event.preventDefault();
  const bounds = chatPanel.getBoundingClientRect();
  const startX = event.clientX, startY = event.clientY;
  chatDrag.setPointerCapture(event.pointerId);
  function move(e) { positionPanel(bounds.left + e.clientX - startX, bounds.top + e.clientY - startY, bounds.width, bounds.height); }
  function finish() { chatDrag.removeEventListener('pointermove', move); chatDrag.removeEventListener('pointerup', finish); chatDrag.removeEventListener('pointercancel', finish); }
  chatDrag.addEventListener('pointermove', move);
  chatDrag.addEventListener('pointerup', finish);
  chatDrag.addEventListener('pointercancel', finish);
});
chatDrag.addEventListener('keydown', event => {
  if (event.target !== chatDrag) return;
  const offsets = {ArrowLeft: [-20, 0], ArrowRight: [20, 0], ArrowUp: [0, -20], ArrowDown: [0, 20]};
  if (!offsets[event.key]) return;
  event.preventDefault();
  const bounds = chatPanel.getBoundingClientRect();
  positionPanel(bounds.left + offsets[event.key][0], bounds.top + offsets[event.key][1], bounds.width, bounds.height);
});

function resizePanel(width, height, bounds) {
  const inset = window.innerWidth <= 550 ? 32 : 48;
  const maxWidth = Math.max(0, Math.min(window.innerWidth - inset, bounds.right));
  const maxHeight = Math.max(0, Math.min(window.innerHeight - inset, bounds.bottom));
  const newWidth = Math.max(Math.min(320, maxWidth), Math.min(maxWidth, width));
  const newHeight = Math.max(Math.min(360, maxHeight), Math.min(maxHeight, height));
  chatPanel.style.width = `${newWidth}px`;
  chatPanel.style.height = `${newHeight}px`;
  positionPanel(bounds.right - newWidth, bounds.bottom - newHeight, newWidth, newHeight);
}

chatResize.addEventListener('pointerdown', event => {
  if (event.button !== 0) return;
  event.preventDefault();
  const bounds = chatPanel.getBoundingClientRect();
  const startX = event.clientX, startY = event.clientY;
  chatResize.setPointerCapture(event.pointerId);
  function move(e) { resizePanel(bounds.width + startX - e.clientX, bounds.height + startY - e.clientY, bounds); }
  function finish() { chatResize.removeEventListener('pointermove', move); chatResize.removeEventListener('pointerup', finish); chatResize.removeEventListener('pointercancel', finish); }
  chatResize.addEventListener('pointermove', move);
  chatResize.addEventListener('pointerup', finish);
  chatResize.addEventListener('pointercancel', finish);
});
chatResize.addEventListener('keydown', event => {
  const offsets = {ArrowLeft: [20, 0], ArrowRight: [-20, 0], ArrowUp: [0, 20], ArrowDown: [0, -20]};
  if (!offsets[event.key]) return;
  event.preventDefault();
  const bounds = chatPanel.getBoundingClientRect();
  resizePanel(bounds.width + offsets[event.key][0], bounds.height + offsets[event.key][1], bounds);
});

function addChatMessage(role, content) {
  const message = document.createElement('div');
  message.className = `chat-message ${role}`;
  if (role === 'assistant' && window.marked && window.DOMPurify) {
    const html = marked.parse(content, {gfm: true, breaks: true});
    const fragment = DOMPurify.sanitize(html, {
      RETURN_DOM_FRAGMENT: true,
      ALLOWED_TAGS: ['p', 'br', 'strong', 'em', 'del', 'ul', 'ol', 'li', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'blockquote', 'pre', 'code', 'a', 'hr', 'table', 'thead', 'tbody', 'tr', 'th', 'td'],
      ALLOWED_ATTR: ['href', 'title', 'start']
    });
    fragment.querySelectorAll('a').forEach(link => {
      try {
        const url = new URL(link.getAttribute('href'));
        if (!['http:', 'https:'].includes(url.protocol)) throw new Error('Unsupported link');
        link.target = '_blank';
        link.rel = 'noopener noreferrer';
      } catch { link.removeAttribute('href'); }
    });
    message.append(fragment);
  } else {
    message.textContent = content;
  }
  chatMessages.append(message);
  chatMessages.scrollTop = chatMessages.scrollHeight;
}

function chatRequestMessages(history, content, model, id) {
  const messages = history.slice(-18).map(message => {
    if (message.role !== 'assistant' || message.content.length <= 29900) return message;
    const characters = Array.from(message.content);
    if (characters.length <= 29900) return message;
    return {role: message.role, content: `${characters.slice(0, 14900).join('')}\n[Earlier response shortened for context.]\n${characters.slice(-14900).join('')}`};
  });
  messages.push({role: 'user', content});
  const size = () => new TextEncoder().encode(JSON.stringify({messages, model, conversation_id: id})).length;
  while (messages.length > 1 && size() > 200000) messages.shift();
  return messages;
}

chatForm.addEventListener('submit', async event => {
  event.preventDefault();
  const content = chatInput.value.trim();
  if (!content || chatSend.disabled) return;
  if (!modelSelect.value) {
    chatStatus.textContent = 'Connect ChatGPT in Settings, then select a model in Chat. Your message is still in the input.';
    return;
  }
  const generation = ++chatGeneration;
  const messages = chatRequestMessages(conversation, content, modelSelect.value, conversationId);
  if (chatMessages.querySelector('.chat-welcome')) chatMessages.replaceChildren();
  addChatMessage('user', content);
  chatInput.value = '';
  chatSend.disabled = true;
  chatHistory.disabled = true;
  newChatButton.disabled = true;
  chatStatus.textContent = 'Thinking and checking market data if needed…';
  const waiting = document.createElement('div');
  waiting.className = 'chat-message assistant chat-waiting';
  waiting.setAttribute('role', 'status');
  const spinner = document.createElement('span'); spinner.className = 'chat-spinner'; spinner.setAttribute('aria-hidden', 'true');
  const waitingText = document.createElement('span'); waitingText.textContent = 'Researching and preparing a response…';
  waiting.append(spinner, waitingText);
  chatMessages.append(waiting);
  chatMessages.scrollTop = chatMessages.scrollHeight;
  try {
    const response = await fetch('/api/chat', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({messages, model: modelSelect.value, conversation_id: conversationId})});
    const data = await response.json();
    if (!response.ok) {
      if (data.user_message_saved) {
        conversation = [...conversation, {role: 'user', content}];
        try { await refreshHistory(conversationId); } catch { /* The saved message remains in the database. */ }
      } else if (generation === chatGeneration && !chatInput.value) {
        chatInput.value = content;
      }
      throw new Error(data.error || 'Chat is unavailable.');
    }
    if (generation !== chatGeneration) return;
    waiting.remove();
    addChatMessage('assistant', data.reply);
    conversation = [...conversation, {role: 'user', content}, {role: 'assistant', content: data.reply}];
    try { await refreshHistory(conversationId); } catch { addChatMessage('error', 'The reply was saved, but the conversation list could not be refreshed.'); }
  } catch (error) {
    if (generation === chatGeneration) addChatMessage('error', error.message || 'Could not reach the local server.');
  } finally {
    waiting.remove();
    window.dispatchEvent(new Event('watchlist-updated'));
    window.dispatchEvent(new Event('alerts-updated'));
    window.dispatchEvent(new Event('paper-updated'));
    if (generation === chatGeneration) { chatSend.disabled = false; chatHistory.disabled = false; newChatButton.disabled = false; chatStatus.textContent = 'Using ChatGPT plan. Manage usage in ChatGPT settings.'; }
  }
});

newChatButton.addEventListener('click', () => {
  chatGeneration++;
  conversation = [];
  conversationId = crypto.randomUUID();
  chatHistory.value = '';
  chatMessages.replaceChildren();
  chatSend.disabled = false;
  chatStatus.textContent = 'New conversation. Using ChatGPT plan when connected.';
  chatInput.focus();
});
