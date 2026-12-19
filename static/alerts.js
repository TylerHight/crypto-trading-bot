const alertList = document.querySelector('#alert-list');
const alertListStatus = document.querySelector('#alert-list-status');
const alertEvents = document.querySelector('#alert-events');
const alertForm = document.querySelector('#alert-form');
const alertStatus = document.querySelector('#alert-form-status');
const alertProduct = document.querySelector('#alert-product');
const alertThreshold = document.querySelector('#alert-threshold');
const alertMinutes = document.querySelector('#alert-minutes');
const alertConfirmation = document.querySelector('#alert-confirmation');
const alertRationale = document.querySelector('#alert-rationale');
const alertSave = document.querySelector('#alert-save');
const cancelEdit = document.querySelector('#alert-edit-cancel');
const notificationButton = document.querySelector('#enable-notifications');
const aiToggle = document.querySelector('#alert-ai-toggle');
const aiJobs = document.querySelector('#alert-ai-jobs');
const aiStatus = document.querySelector('#alert-ai-status');
let aiEnabled = true;
let aiRequestId = 0;
const alertHistoryPanel = document.querySelector('#alert-history-panel');
const alertHistoryList = document.querySelector('#alert-history-list');
const alertHistoryMore = document.querySelector('#alert-history-more');
const alertHistoryRefresh = document.querySelector('#alert-history-refresh');
const alertFilterMarket = document.querySelector('#alert-filter-market');
const alertFilterStatus = document.querySelector('#alert-filter-status');
const historyFilterMarket = document.querySelector('#history-filter-market');
const historyFilterAction = document.querySelector('#history-filter-action');
const emailPanel = document.querySelector('#alert-email-panel');
const emailForm = document.querySelector('#alert-email-form');
const emailSender = document.querySelector('#alert-email-sender');
const emailRecipient = document.querySelector('#alert-email-recipient');
const emailPassword = document.querySelector('#alert-email-password');
const emailStatus = document.querySelector('#alert-email-status');
const emailDeliveries = document.querySelector('#alert-email-deliveries');
let latestAlertRules = null;
let latestAlertEvents = [];
let historyFilterTimer;
let alertHistoryNext = null;
let alertHistoryRequest = 0;
let editingAlert = null;
let alertCursor = null;
let browserNotificationsEnabled = false;
let alertFetchId = 0;

const confirmationLabels = {
  none: 'Price hold only',
  volume: '15m volume above the average of the previous four 15m periods',
  momentum: 'Latest 1m close above the close 15m earlier',
  btc_recovery: 'BTC-USD 1m close above its close 60m earlier',
  volume_momentum: '15m volume above the prior four-period average AND close above 15m ago',
  volume_btc_recovery: '15m volume above the prior four-period average AND BTC close above 60m ago',
  volume_momentum_btc_recovery: 'Volume, 15m momentum, and BTC 60m comparison all required'
};

function alertNode(tag, className, content) {
  const node = document.createElement(tag); node.className = className; node.textContent = content; return node;
}

async function refreshAlertAutomation(body) {
  const requestId = ++aiRequestId;
  try {
    const options = body ? {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)} : {};
    const response = await fetch('/api/alert-automation', options);
    if (!response.ok) throw new Error('Unable to update assistant automation.');
    const data = await response.json();
    if (requestId !== aiRequestId) return;
    aiEnabled = data.enabled;
    aiToggle.textContent = aiEnabled ? 'Pause automation' : 'Resume automation';
    aiStatus.textContent = aiEnabled ? 'Enabled for new alerts.' : 'Paused. Pending work waits until resumed.';
    aiJobs.replaceChildren();
    if (!data.jobs.length) aiJobs.append(alertNode('p', 'alert-intro', 'No automatic reviews yet.'));
    data.jobs.forEach(job => {
      const row = alertNode('div', 'alert-history-row', '');
      row.append(alertNode('strong', '', `${job.product} · ${job.status.replaceAll('_', ' ')}${job.order_id ? ` · Paper order #${job.order_id}` : ''}`));
      row.append(alertNode('p', '', `Triggered ${new Date(job.triggered_at * 1000).toLocaleString()}${job.error ? ` · ${job.error}` : ''}`));
      const actions = alertNode('div', 'alert-actions', '');
      if (job.status !== 'pending') {
        const open = alertNode('button', 'alert-button', 'Open conversation'); open.type = 'button';
        open.addEventListener('click', () => window.dispatchEvent(new CustomEvent('open-assistant-conversation', {detail: job.conversation_id})));
        actions.append(open);
      }
      if (job.status === 'failed') {
        const retry = alertNode('button', 'alert-button', 'Retry'); retry.type = 'button';
        retry.addEventListener('click', () => refreshAlertAutomation({action: 'retry', event_id: job.event_id}));
        actions.append(retry);
      }
      row.append(actions); aiJobs.append(row);
    });
  } catch {
    if (requestId === aiRequestId) aiStatus.textContent = 'Unable to load assistant automation.';
  }
}
aiToggle.addEventListener('click', () => refreshAlertAutomation({action: 'set', enabled: !aiEnabled}));
document.querySelector('#alert-ai-refresh').addEventListener('click', () => refreshAlertAutomation());

function statusBadge(status, historical = false) {
  const labels = {monitoring: 'Active', triggered: 'Triggered', cancelled: 'Cancelled', data_unavailable: 'Data unavailable'};
  const text = labels[status] || status.replaceAll('_', ' ');
  const badge = alertNode('span', `alert-status alert-status-${status}`, historical ? `Status then: ${text}` : text);
  return badge;
}

async function emailRequest(body) {
  const response = await fetch('/api/alert-email', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Unable to update email notifications.');
  return data;
}

function showEmailSettings(data) {
  if (data.sender) emailSender.value = data.sender;
  if (data.recipient) emailRecipient.value = data.recipient;
  emailStatus.textContent = data.enabled ? 'Email alerts enabled. Test the connection to confirm setup.' : 'Email alerts are disabled.';
  emailDeliveries.replaceChildren();
  data.deliveries.forEach(item => {
    const label = {sent: 'Accepted by Gmail', pending: 'Pending or retrying', failed: 'Failed'}[item.status] || item.status;
    const kind = {alert: 'Alert', order: 'Paper order', fill: 'Paper fill'}[item.kind] || 'Notification';
    emailDeliveries.append(alertNode('p', '', `${kind} · ${item.product} · ${label} · ${new Date(item.updated_at * 1000).toLocaleString()}${item.last_error ? ` · ${item.last_error}` : ''}`));
  });
}

async function loadEmailSettings() {
  try { showEmailSettings(await emailRequest({action: 'status'})); }
  catch (error) { emailStatus.textContent = error.message; }
}
emailPanel.addEventListener('toggle', () => { if (emailPanel.open) loadEmailSettings(); });
emailForm.addEventListener('submit', async event => {
  event.preventDefault(); emailStatus.textContent = 'Saving…';
  try { const data = await emailRequest({action: 'save', sender: emailSender.value.trim(), recipient: emailRecipient.value.trim(), password: emailPassword.value}); emailPassword.value = ''; showEmailSettings(data); }
  catch (error) { emailStatus.textContent = error.message; }
});
document.querySelector('#alert-email-test').addEventListener('click', async () => {
  emailStatus.textContent = 'Sending test…';
  try { await emailRequest({action: 'test'}); emailStatus.textContent = 'Gmail accepted the test message. Check your inbox.'; }
  catch (error) { emailStatus.textContent = error.message; }
});
document.querySelector('#alert-email-disable').addEventListener('click', async () => {
  try { showEmailSettings(await emailRequest({action: 'disable'})); }
  catch (error) { emailStatus.textContent = error.message; }
});
document.querySelector('#alert-email-retry').addEventListener('click', async () => {
  try { showEmailSettings(await emailRequest({action: 'retry'})); emailStatus.textContent = 'Failed messages are queued to retry.'; }
  catch (error) { emailStatus.textContent = error.message; }
});
document.querySelector('#alert-email-refresh').addEventListener('click', loadEmailSettings);

async function loadAlertHistory(append = false) {
  const request = ++alertHistoryRequest;
  const offset = append ? alertHistoryNext : 0;
  if (offset === null) return;
  alertHistoryMore.disabled = true;
  alertHistoryRefresh.disabled = true;
  if (!append) alertHistoryList.replaceChildren(alertNode('p', 'alert-intro', 'Loading alert history…'));
  try {
    const params = new URLSearchParams({offset: String(offset)});
    const market = historyFilterMarket.value.trim();
    if (market) params.set('product', market);
    if (historyFilterAction.value !== 'all') params.set('action', historyFilterAction.value);
    const response = await fetch(`/api/alert-history?${params}`);
    if (!response.ok) throw new Error('Unable to load alert history.');
    const data = await response.json();
    if (request !== alertHistoryRequest) return;
    if (!append) alertHistoryList.replaceChildren();
    if (!data.changes.length && !append) alertHistoryList.append(alertNode('p', 'alert-intro', 'No alert history matches these filters.'));
    data.changes.forEach(change => {
      const row = alertNode('div', 'alert-history-row', '');
      const label = change.action === 'baseline' ? 'Baseline saved' : change.action.charAt(0).toUpperCase() + change.action.slice(1);
      const meta = alertNode('div', 'alert-history-time', `${label} · ${new Date(change.recorded_at * 1000).toLocaleString()} · Alert #${change.alert_id}`);
      row.append(meta, statusBadge(change.status, true));
      const pair = alertNode('button', 'market-link alert-market', change.product);
      pair.type = 'button';
      pair.setAttribute('aria-label', `Show historical ${change.product} alert in price history`);
      const description = `${change.product} above ${change.threshold} for ${change.hold_minutes} min · ${confirmationLabels[change.confirmation] || change.confirmation}`;
      pair.addEventListener('click', () => window.dispatchEvent(new CustomEvent('select-market', {detail: {product: change.product, alert: {product: change.product, threshold: change.threshold, message: description, historical: true, label: 'Historical alert', triggeredAt: change.status === 'triggered' ? change.triggered_at : null, holdMinutes: change.hold_minutes}}})));
      const title = alertNode('strong', '', '');
      title.append(pair, document.createTextNode(` above ${change.threshold} for ${change.hold_minutes} min`));
      row.append(title, alertNode('p', '', confirmationLabels[change.confirmation] || change.confirmation));
      if (change.rationale) row.append(alertNode('p', '', `Why: ${change.rationale}`));
      alertHistoryList.append(row);
    });
    alertHistoryNext = data.next_offset;
    alertHistoryMore.hidden = alertHistoryNext === null;
  } catch {
    if (request === alertHistoryRequest) {
      if (!append) alertHistoryList.replaceChildren();
      alertHistoryList.append(alertNode('p', 'error', 'Unable to load alert history. Try refreshing.'));
    }
  } finally {
    if (request === alertHistoryRequest) { alertHistoryMore.disabled = false; alertHistoryRefresh.disabled = false; }
  }
}

alertHistoryPanel.addEventListener('toggle', () => { if (alertHistoryPanel.open) loadAlertHistory(); });
alertHistoryRefresh.addEventListener('click', () => loadAlertHistory());
alertHistoryMore.addEventListener('click', () => loadAlertHistory(true));
historyFilterMarket.addEventListener('input', () => { clearTimeout(historyFilterTimer); ++alertHistoryRequest; alertHistoryMore.hidden = true; historyFilterTimer = setTimeout(() => { if (alertHistoryPanel.open) loadAlertHistory(); }, 250); });
historyFilterAction.addEventListener('change', () => { clearTimeout(historyFilterTimer); if (alertHistoryPanel.open) loadAlertHistory(); });

async function changeAlert(body) {
  const response = await fetch('/api/alerts', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Unable to update monitor.');
  return data;
}

function resetAlertEditor() {
  editingAlert = null; alertForm.reset(); alertSave.textContent = 'Create monitor'; cancelEdit.hidden = true;
}

function beginEdit(rule) {
  editingAlert = rule.id; alertProduct.value = rule.product; alertThreshold.value = rule.threshold;
  alertMinutes.value = rule.hold_minutes; alertConfirmation.value = rule.confirmation; alertRationale.value = rule.rationale;
  alertSave.textContent = 'Save changes'; cancelEdit.hidden = false; alertStatus.textContent = 'Saving changes restarts the hold timer.';
  document.querySelector('.alert-editor').open = true; alertProduct.focus();
}

async function refreshAlerts() {
  const requestId = ++alertFetchId;
  try {
    const response = await fetch('/api/alerts');
    if (!response.ok) throw new Error('Unable to load monitors.');
    const data = await response.json();
    if (requestId !== alertFetchId) return;
    latestAlertRules = data.alerts;
    latestAlertEvents = data.events;
    renderAlertRules();
    window.dispatchEvent(new CustomEvent('alert-rules-refreshed', {detail: data.alerts.map(rule => ({id: rule.id, product: rule.product, threshold: rule.threshold, holdMinutes: rule.hold_minutes, confirmation: confirmationLabels[rule.confirmation] || rule.confirmation, status: rule.status, triggeredAt: rule.status === 'triggered' ? rule.triggered_at : null}))}));
    const maxId = data.events.reduce((highest, event) => Math.max(highest, event.id), 0);
    if (alertCursor !== null && browserNotificationsEnabled && 'Notification' in window && Notification.permission === 'granted') {
      data.events.filter(event => event.id > alertCursor).reverse().forEach(event => {
        try { new Notification('Spotlight price monitor', {body: event.message}); } catch { /* In-app event remains available. */ }
      });
    }
    if (alertCursor !== null && maxId > alertCursor && alertHistoryPanel.open) loadAlertHistory();
    alertCursor = Math.max(alertCursor || 0, maxId);
  } catch {
    if (requestId === alertFetchId) alertList.replaceChildren(alertNode('p', 'error', 'Unable to reach the monitor service. Alerts may not be running.'));
  }
}

function renderAlertRules() {
    if (!latestAlertRules) return;
    const market = alertFilterMarket.value.trim().toUpperCase();
    const status = alertFilterStatus.value;
    const filtered = latestAlertRules.filter(rule => rule.product.includes(market) && (status === 'all' || rule.status === status));
    alertList.replaceChildren();
    alertEvents.replaceChildren();
    const events = (status === 'all' || status === 'triggered') ? latestAlertEvents.filter(event => !event.hidden && event.product.includes(market)).slice(0, 10) : [];
    if (events.length) {
      events.forEach(event => {
        const row = alertNode('p', '', `${new Date(event.triggered_at * 1000).toLocaleString()} · `);
        const pair = alertNode('button', 'market-link alert-market', event.product);
        pair.type = 'button';
        pair.setAttribute('aria-label', `Show ${event.product} in price history`);
        const rule = latestAlertRules.find(item => item.id === event.alert_id);
        pair.addEventListener('click', () => window.dispatchEvent(new CustomEvent('select-market', {detail: {product: event.product, alert: {product: event.product, threshold: event.threshold, message: event.message, historical: true, triggeredAt: event.triggered_at, holdMinutes: rule && rule.hold_minutes}}})));
        row.append(pair, document.createTextNode(` · ${event.message}`));
        alertEvents.append(row);
      });
    } else alertEvents.append(alertNode('p', '', 'No recent triggers match these filters.'));
    if (!filtered.length) alertList.append(alertNode('p', 'alert-intro', latestAlertRules.length ? 'No alerts match these filters.' : 'No monitors yet. Ask the assistant to set one, or create one below.'));
    filtered.forEach(rule => {
      const row = alertNode('div', 'alert-row', ''), text = alertNode('div', '', ''), actions = alertNode('div', 'alert-row-actions', '');
      const pair = alertNode('button', 'market-link alert-market', rule.product);
      pair.type = 'button';
      pair.setAttribute('aria-label', `Show ${rule.product} alert in price history`);
      pair.addEventListener('click', () => window.dispatchEvent(new CustomEvent('select-market', {detail: {product: rule.product, alert: {id: rule.id, product: rule.product, threshold: rule.threshold, holdMinutes: rule.hold_minutes, confirmation: confirmationLabels[rule.confirmation] || rule.confirmation, status: rule.status, triggeredAt: rule.status === 'triggered' ? rule.triggered_at : null}}})));
      const heading = alertNode('strong', '', '');
      heading.append(pair, document.createTextNode(` above ${rule.threshold} for ${rule.hold_minutes} min`));
      text.append(heading, statusBadge(rule.status));
      text.append(alertNode('p', '', confirmationLabels[rule.confirmation] || rule.confirmation));
      if (rule.rationale) text.append(alertNode('p', '', `Why: ${rule.rationale}`));
      if (rule.last_checked) text.append(alertNode('p', '', `Last checked ${new Date(rule.last_checked * 1000).toLocaleString()}${rule.last_error ? ` · ${rule.last_error.replaceAll('_', ' ')}` : ''}`));
      if (['monitoring', 'data_unavailable'].includes(rule.status)) {
        const edit = alertNode('button', 'alert-button', 'Edit'); edit.type = 'button'; edit.addEventListener('click', () => beginEdit(rule));
        const cancel = alertNode('button', 'alert-button', 'Cancel'); cancel.type = 'button';
        cancel.addEventListener('click', async () => { try { await changeAlert({action: 'cancel', id: rule.id}); alertListStatus.textContent = 'Alert cancelled.'; await refreshAlerts(); if (alertHistoryPanel.open) loadAlertHistory(); } catch (error) { alertListStatus.textContent = error.message; } });
        actions.append(edit, cancel);
      } else if (rule.status === 'triggered') {
        const hide = alertNode('button', 'alert-button', 'Move to history'); hide.type = 'button';
        hide.addEventListener('click', async () => { try { await changeAlert({action: 'hide', id: rule.id}); alertListStatus.textContent = 'Triggered alert moved to history.'; await refreshAlerts(); if (alertHistoryPanel.open) loadAlertHistory(); } catch (error) { alertListStatus.textContent = error.message; } });
        actions.append(hide);
      }
      row.append(text, actions); alertList.append(row);
    });
}

alertFilterMarket.addEventListener('input', renderAlertRules);
alertFilterStatus.addEventListener('change', renderAlertRules);

alertForm.addEventListener('submit', async event => {
  event.preventDefault(); alertSave.disabled = true; alertStatus.textContent = 'Saving monitor…';
  const body = {action: editingAlert === null ? 'create' : 'edit', product: alertProduct.value.trim().toUpperCase(),
    threshold: alertThreshold.value, hold_minutes: Number(alertMinutes.value), confirmation: alertConfirmation.value, rationale: alertRationale.value};
  if (editingAlert !== null) body.id = editingAlert;
  try { await changeAlert(body); resetAlertEditor(); alertStatus.textContent = 'Monitor saved. Its hold timer starts now.'; await refreshAlerts(); if (alertHistoryPanel.open) loadAlertHistory(); }
  catch (error) { alertStatus.textContent = error.message || 'Could not save the monitor.'; }
  finally { alertSave.disabled = false; }
});
cancelEdit.addEventListener('click', () => { resetAlertEditor(); alertStatus.textContent = ''; });
notificationButton.addEventListener('click', async () => {
  if (!('Notification' in window)) { notificationButton.textContent = 'Browser notifications unavailable'; return; }
  try {
    const permission = await Notification.requestPermission();
    browserNotificationsEnabled = permission === 'granted';
    notificationButton.textContent = browserNotificationsEnabled ? 'Browser notifications enabled' : 'Browser notifications not enabled';
  } catch { notificationButton.textContent = 'Browser notifications unavailable'; }
});
window.addEventListener('alerts-updated', () => { refreshAlerts(); if (alertHistoryPanel.open) loadAlertHistory(); });
document.addEventListener('visibilitychange', () => { if (!document.hidden) refreshAlerts(); });
refreshAlerts();
refreshAlertAutomation();
setInterval(refreshAlerts, 15000);
setInterval(() => { if (!document.hidden) refreshAlertAutomation(); }, 15000);
