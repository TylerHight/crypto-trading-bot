const paperWorkspace = document.querySelector('#workspace-paper');
const paperForm = document.querySelector('#paper-order-form');
const paperFields = paperForm.elements;
const paperStatus = document.querySelector('#paper-status');
const paperStats = document.querySelector('#paper-stats');
const paperOrders = document.querySelector('#paper-orders');
const paperFills = document.querySelector('#paper-fills');
const cashChart = document.querySelector('#paper-cash-chart');
const cashSelector = document.querySelector('#paper-cash-select');
const cashReadout = document.querySelector('#paper-cash-readout');
const cashForm = document.querySelector('#paper-cash-form');
const cashStatus = document.querySelector('#paper-cash-status');
const portfolioChart = document.querySelector('#paper-portfolio-chart');
const portfolioSelector = document.querySelector('#paper-portfolio-select');
const portfolioReadout = document.querySelector('#paper-portfolio-readout');
const portfolioNote = document.querySelector('#paper-portfolio-note');
const paperUsd = new Intl.NumberFormat(undefined, {style: 'currency', currency: 'USD'});
const paperPrice = new Intl.NumberFormat(undefined, {maximumSignificantDigits: 10});
let paperRefreshId = 0;
let paperBusy = false;
let cashPoints = [];
let cashMarkers = [];
let portfolioPoints = [];
let portfolioMarkers = [];

function paperNode(tag, text, className) {
  const node = document.createElement(tag);
  node.textContent = text;
  if (className) node.className = className;
  return node;
}

function usd(value) {
  return value === null ? 'Unavailable' : paperUsd.format(Number(value));
}

function readable(value) {
  return value.replaceAll('_', ' ');
}

function syncPaperEntry() {
  const stop = paperFields.entry_type.value === 'stop_market';
  document.querySelector('#paper-budget-label').hidden = !stop;
  paperFields.budget.disabled = !stop;
  paperFields.budget.required = stop;
  document.querySelector('#paper-entry-label').textContent = stop ? 'STOP TRIGGER (USD)' : 'LIMIT PRICE (USD)';
  document.querySelector('#paper-entry-help').textContent = stop
    ? 'A buy stop-market triggers at or above the stop price. A gap can increase the fill price, up to your maximum spend.'
    : 'A buy limit can fill at the limit price or lower. Attached exits activate after the buy fills.';
}

const cashEventLabels = {
  buy: 'Buy', sell: 'Sell', adjustment: 'Cash adjustment',
  prior_balance: 'Previous balance', starting_balance: 'Starting balance',
};
const cashEventColors = {buy: '#a94236', sell: '#226649', adjustment: '#6450a0'};

function drawCashChart() {
  if (!cashPoints.length || paperWorkspace.hidden) return;
  const {width, height} = cashChart.getBoundingClientRect();
  if (width < 160 || !height) return;
  const scale = window.devicePixelRatio || 1;
  cashChart.width = Math.round(width * scale);
  cashChart.height = Math.round(height * scale);
  const ctx = cashChart.getContext('2d');
  if (!ctx) return;
  ctx.scale(scale, scale);
  ctx.font = '11px system-ui';
  const values = cashPoints.map(point => Number(point.balance_usd));
  const min = Math.min(...values);
  const max = Math.max(...values);
  const padding = Math.max((max - min) * 0.13, 1);
  const low = Math.max(0, min - padding);
  const high = max + padding;
  const left = Math.ceil(ctx.measureText(usd(high)).width) + 14;
  const right = width - 12;
  const top = 13;
  const bottom = height - 29;

  const firstTime = cashPoints[0].recorded_at ?? Date.now() / 1000;
  const times = [firstTime];
  for (const point of cashPoints.slice(1)) {
    times.push(Math.max(times[times.length - 1], point.recorded_at));
  }
  const lastTime = times[times.length - 1];
  const duration = Math.max(lastTime - firstTime, 1);
  cashMarkers = values.map((value, index) => ({
    x: left + 6 + (times[index] - firstTime) / duration * (right - left - 12),
    y: bottom - (value - low) / (high - low) * (bottom - top),
  }));

  ctx.strokeStyle = '#e1e9df';
  ctx.fillStyle = '#526d5a';
  ctx.textAlign = 'right';
  ctx.textBaseline = 'middle';
  for (const fraction of [0, 0.5, 1]) {
    const y = bottom - fraction * (bottom - top);
    ctx.beginPath();
    ctx.moveTo(left, y);
    ctx.lineTo(right, y);
    ctx.stroke();
    ctx.fillText(usd(low + fraction * (high - low)), left - 8, y);
  }
  if (cashPoints.length > 1) {
    const timeFormat = new Intl.DateTimeFormat(undefined, duration > 86400
      ? {month: 'short', day: 'numeric', year: 'numeric'}
      : {hour: 'numeric', minute: '2-digit', second: '2-digit'});
    ctx.textAlign = 'left';
    ctx.fillText(timeFormat.format(firstTime * 1000), left, bottom + 17);
    if (lastTime !== firstTime && right - left > 150) {
      ctx.textAlign = 'right';
      ctx.fillText(timeFormat.format(lastTime * 1000), right, bottom + 17);
    }
  }

  ctx.strokeStyle = '#365a47';
  ctx.lineWidth = 2;
  ctx.beginPath();
  ctx.moveTo(left, cashMarkers[0].y);
  cashMarkers.forEach((marker, index) => {
    ctx.lineTo(marker.x, index ? cashMarkers[index - 1].y : marker.y);
    ctx.lineTo(marker.x, marker.y);
  });
  ctx.lineTo(right, cashMarkers[cashMarkers.length - 1].y);
  ctx.stroke();

  cashMarkers.forEach(({x, y}, index) => {
    const kind = cashPoints[index].kind;
    const color = cashEventColors[kind];
    if (!color) return;
    if (kind === 'adjustment') {
      ctx.beginPath();
      ctx.moveTo(x, y - 5);
      ctx.lineTo(x + 5, y);
      ctx.lineTo(x, y + 5);
      ctx.lineTo(x - 5, y);
    } else {
      const direction = kind === 'buy' ? 1 : -1;
      ctx.beginPath();
      ctx.moveTo(x, y + 5 * direction);
      ctx.lineTo(x - 5, y - 4 * direction);
      ctx.lineTo(x + 5, y - 4 * direction);
    }
    ctx.closePath();
    ctx.fillStyle = color;
    ctx.fill();
  });
  const selected = cashMarkers[Number(cashSelector.value)];
  ctx.strokeStyle = '#263e30';
  ctx.lineWidth = 1.5;
  ctx.beginPath();
  ctx.arc(selected.x, selected.y, 8, 0, 2 * Math.PI);
  ctx.stroke();
}

function selectCashPoint(index) {
  const point = cashPoints[index];
  if (!point) return;
  cashSelector.value = String(index);
  const parts = [cashEventLabels[point.kind]];
  if (point.product) parts.push(`${point.product} order #${point.order_id}`);
  if (point.delta_usd !== undefined) parts.push(`${Number(point.delta_usd) > 0 ? '+' : ''}${usd(point.delta_usd)}`);
  parts.push(`Balance ${usd(point.balance_usd)}`);
  if (point.delta_usd !== undefined) parts.push(new Date(point.recorded_at * 1000).toLocaleString());
  cashReadout.textContent = parts.join(' · ');
  cashSelector.setAttribute('aria-valuetext', cashReadout.textContent);
  drawCashChart();
}

function renderCashHistory(history) {
  const wasAtEnd = Number(cashSelector.value) === Number(cashSelector.max);
  cashPoints = history.points;
  cashSelector.max = String(cashPoints.length - 1);
  cashSelector.disabled = cashPoints.length <= 1;
  document.querySelector('#paper-cash-range-note').hidden = !history.has_earlier_events;
  selectCashPoint(wasAtEnd ? cashPoints.length - 1 : Number(cashSelector.value));
}

function drawPortfolioChart() {
  if (!portfolioPoints.length || paperWorkspace.hidden) return;
  const {width, height} = portfolioChart.getBoundingClientRect();
  if (width < 160 || !height) return;
  const ratio = window.devicePixelRatio || 1;
  portfolioChart.width = Math.round(width * ratio);
  portfolioChart.height = Math.round(height * ratio);
  const ctx = portfolioChart.getContext('2d');
  if (!ctx) return;
  ctx.scale(ratio, ratio);
  ctx.font = '11px system-ui';
  const values = portfolioPoints.map(point => Number(point.total_usd));
  const min = Math.min(...values), max = Math.max(...values);
  const padding = Math.max((max - min) * 0.13, 1);
  const low = Math.max(0, min - padding), high = max + padding;
  const left = Math.ceil(ctx.measureText(usd(high)).width) + 14;
  const right = width - 12, top = 13, bottom = height - 29;
  const first = portfolioPoints[0].recorded_at;
  const last = portfolioPoints[portfolioPoints.length - 1].recorded_at;
  const duration = Math.max(last - first, 1);
  portfolioMarkers = portfolioPoints.map((point, index) => ({
    x: left + 6 + (point.recorded_at - first) / duration * (right - left - 12),
    y: bottom - (values[index] - low) / (high - low) * (bottom - top),
  }));
  ctx.strokeStyle = '#e1e9df'; ctx.fillStyle = '#526d5a'; ctx.textAlign = 'right'; ctx.textBaseline = 'middle';
  for (const fraction of [0, 0.5, 1]) {
    const y = bottom - fraction * (bottom - top);
    ctx.beginPath(); ctx.moveTo(left, y); ctx.lineTo(right, y); ctx.stroke();
    ctx.fillText(usd(low + fraction * (high - low)), left - 8, y);
  }
  const format = new Intl.DateTimeFormat(undefined, duration > 86400
    ? {month: 'short', day: 'numeric', year: 'numeric'} : {hour: 'numeric', minute: '2-digit'});
  ctx.textAlign = 'left'; ctx.fillText(format.format(first * 1000), left, bottom + 17);
  if (last !== first && right - left > 150) { ctx.textAlign = 'right'; ctx.fillText(format.format(last * 1000), right, bottom + 17); }
  ctx.strokeStyle = '#5274a5'; ctx.lineWidth = 2; ctx.beginPath();
  portfolioMarkers.forEach((point, index) => {
    if (!index || (portfolioPoints[index].recorded_at - portfolioPoints[index - 1].recorded_at > 90 && !portfolioPoints[index].cash_continuity)) ctx.moveTo(point.x, point.y);
    else ctx.lineTo(point.x, point.y);
  });
  ctx.stroke();
  portfolioMarkers.forEach(point => { ctx.fillStyle = '#5274a5'; ctx.beginPath(); ctx.arc(point.x, point.y, 3, 0, Math.PI * 2); ctx.fill(); });
  const selected = portfolioMarkers[Number(portfolioSelector.value)];
  ctx.strokeStyle = '#263e30'; ctx.lineWidth = 1.5; ctx.beginPath(); ctx.arc(selected.x, selected.y, 8, 0, 2 * Math.PI); ctx.stroke();
}

function selectPortfolioPoint(index) {
  const point = portfolioPoints[index];
  if (!point) return;
  portfolioSelector.value = String(index);
  portfolioReadout.textContent = `Total ${usd(point.total_usd)} · Cash ${usd(point.cash_usd)} · Assets after estimated fees ${usd(point.assets_usd)} · ${new Date(point.recorded_at * 1000).toLocaleString()}${point.current ? ' · current estimate' : ''}`;
  portfolioSelector.setAttribute('aria-valuetext', portfolioReadout.textContent);
  drawPortfolioChart();
}

function renderPortfolioHistory(data) {
  const wasAtEnd = Number(portfolioSelector.value) === Number(portfolioSelector.max);
  portfolioPoints = [...data.portfolio_history.points];
  if (data.estimated_equity_usd !== null) {
    portfolioPoints.push({recorded_at: Date.now() / 1000, cash_usd: data.cash_usd,
      assets_usd: Number(data.estimated_equity_usd) - Number(data.cash_usd), total_usd: data.estimated_equity_usd, current: true, cash_continuity: data.portfolio_history.cash_continuity_to_now});
  }
  portfolioSelector.max = String(Math.max(portfolioPoints.length - 1, 0));
  portfolioSelector.disabled = portfolioPoints.length <= 1;
  portfolioNote.textContent = (data.portfolio_history.has_earlier_events ? 'Showing the latest 2,000 recorded values. ' : 'History begins when portfolio tracking starts. ') + 'Cash-only periods with no transactions are connected. Other gaps indicate unavailable valuations.';
  if (portfolioPoints.length) selectPortfolioPoint(wasAtEnd ? portfolioPoints.length - 1 : Math.min(Number(portfolioSelector.value), portfolioPoints.length - 1));
  else portfolioReadout.textContent = 'Portfolio value is unavailable until a fresh bid is available for every position.';
}

function renderPaper(data) {
  const metrics = [
    ['Cash balance', data.cash_usd], ['Available USD', data.available_usd], ['Reserved USD', data.reserved_usd],
    ['Portfolio value', data.estimated_equity_usd], ['Realized P&L', data.realized_pnl_usd],
    ['Fees paid', data.fees_usd],
  ];
  paperStats.replaceChildren(...metrics.map(([label, value]) => {
    const card = paperNode('div', '', 'paper-stat');
    card.append(paperNode('span', label), paperNode('strong', usd(value)));
    return card;
  }));
  renderCashHistory(data.cash_history);
  renderPortfolioHistory(data);

  const orders = [...data.positions, ...data.orders, ...data.recent_orders];
  paperOrders.replaceChildren();
  if (!orders.length) paperOrders.append(paperNode('p', 'No paper orders yet.', 'history-meta'));
  for (const order of orders) {
    const row = paperNode('div', '', 'paper-order');
    const summary = paperNode('div', '');
    const type = order.entry_type === 'limit' ? 'Buy limit' : 'Buy stop-market';
    const price = paperPrice.format(Number(order.entry_price));
    const status = order.status === 'open' && order.exit_reason
      ? `exit queued (${readable(order.exit_reason)})` : readable(order.status);
    const openChart = paperNode('button', `#${order.id} · ${order.product} · ${status}`, 'market-link paper-chart-link');
    openChart.type = 'button';
    openChart.setAttribute('aria-label', `Show paper order ${order.id} for ${order.product} on the price chart`);
    openChart.addEventListener('click', () => window.dispatchEvent(new CustomEvent('select-market', {detail: {product: order.product, paperOrder: order}})));
    summary.append(openChart);
    summary.append(paperNode('p', `${type} · ${order.quantity} units · $${price}`));
    const exits = [
      order.stop_loss && `Stop-loss $${paperPrice.format(order.stop_loss)}`,
      order.take_profit && `Take-profit $${paperPrice.format(order.take_profit)}`,
    ].filter(Boolean);
    if (exits.length) summary.append(paperNode('p', exits.join(' · ')));
    if (order.max_hold_minutes) {
      const label = order.exit_at ? `Time exit ${new Date(order.exit_at * 1000).toLocaleString()}` : `Max hold ${order.max_hold_minutes} min after fill`;
      summary.append(paperNode('p', label));
    }
    if (order.cost_basis) {
      const fresh = order.mark && Date.now() / 1000 - order.mark.observed_at <= 45;
      const estimate = fresh ? usd(order.estimated_pnl) : 'awaiting fresh quote';
      summary.append(paperNode('p', `Cost basis ${usd(order.cost_basis)} · Estimated P&L ${estimate}`));
    }
    if (order.detail) summary.append(paperNode('p', order.detail));
    row.append(summary);
    const pending = ['pending', 'entry_triggered'].includes(order.status);
    if (pending || (order.status === 'open' && !order.exit_reason)) {
      const action = paperNode('button', pending ? 'Cancel order' : 'Close position', 'alert-button');
      action.type = 'button';
      action.dataset.paperAction = pending ? 'cancel' : 'close';
      action.dataset.paperId = order.id;
      row.append(action);
    }
    paperOrders.append(row);
  }

  paperFills.replaceChildren();
  if (!data.fills.length) paperFills.append(paperNode('p', 'Fills will appear here.', 'history-meta'));
  for (const fill of data.fills) {
    const row = paperNode('div', '', 'paper-order');
    const summary = paperNode('div', '');
    summary.append(paperNode('strong', `#${fill.order_id} · ${fill.side.toUpperCase()} ${fill.product} · ${fill.quantity} at $${paperPrice.format(fill.price)}`),
      paperNode('p', `${usd(fill.gross)} gross · ${usd(fill.fee)} ${fill.liquidity} fee · ${readable(fill.reason)} · ${new Date(fill.filled_at * 1000).toLocaleString()}`));
    row.append(summary);
    paperFills.append(row);
  }
}

async function paperRequest(body) {
  const options = body ? {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)} : {};
  const response = await fetch('/api/paper', options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'The practice wallet could not complete the request.');
  return data;
}

async function refreshPaper() {
  if (paperWorkspace.hidden) return;
  const request = ++paperRefreshId;
  try {
    const data = await paperRequest();
    if (request !== paperRefreshId) return;
    renderPaper(data);
    if (paperStatus.textContent === 'Loading practice wallet…' || paperStatus.dataset.refreshError) {
      paperStatus.textContent = '';
      delete paperStatus.dataset.refreshError;
    }
  } catch {
    if (request === paperRefreshId) {
      paperStatus.dataset.refreshError = 'true';
      paperStatus.textContent = 'Could not refresh the practice wallet. Check that the app server is running.';
    }
  }
}

async function submitPaperAction(body, button, message, status = paperStatus) {
  if (paperBusy) return;
  paperBusy = true;
  button.disabled = true;
  delete paperStatus.dataset.refreshError;
  try {
    const data = await paperRequest(body);
    await refreshPaper();
    status.textContent = message(data);
  } catch (error) {
    status.textContent = error.message;
  } finally {
    paperBusy = false;
    button.disabled = false;
  }
}

cashSelector.addEventListener('input', () => selectCashPoint(Number(cashSelector.value)));
portfolioSelector.addEventListener('input', () => selectPortfolioPoint(Number(portfolioSelector.value)));
portfolioChart.addEventListener('pointerdown', event => {
  if (!portfolioMarkers.length) return;
  const bounds = portfolioChart.getBoundingClientRect();
  const x = event.clientX - bounds.left, y = event.clientY - bounds.top;
  const distance = point => Math.hypot(point.x - x, point.y - y);
  const nearest = portfolioMarkers.reduce((best, point, index) => distance(point) < distance(portfolioMarkers[best]) ? index : best, 0);
  selectPortfolioPoint(nearest);
});
cashChart.addEventListener('pointerdown', event => {
  if (!cashMarkers.length) return;
  const bounds = cashChart.getBoundingClientRect();
  const x = event.clientX - bounds.left;
  const y = event.clientY - bounds.top;
  const distance = marker => Math.hypot(marker.x - x, marker.y - y);
  const nearest = cashMarkers.reduce((best, marker, index) =>
    distance(marker) < distance(cashMarkers[best]) ? index : best, 0);
  selectCashPoint(nearest);
});
new ResizeObserver(drawCashChart).observe(cashChart);
new ResizeObserver(drawPortfolioChart).observe(portfolioChart);
cashForm.addEventListener('submit', event => {
  event.preventDefault();
  const button = event.submitter || cashForm.querySelector('button');
  submitPaperAction({action: 'set_cash', amount: cashForm.elements.amount.value}, button,
    result => `Simulated cash set to ${usd(result.cash_usd)}.`, cashStatus);
});

paperFields.entry_type.addEventListener('change', syncPaperEntry);
paperForm.addEventListener('submit', event => {
  event.preventDefault();
  const data = Object.fromEntries(new FormData(paperForm));
  submitPaperAction({
    action: 'place',
    product: data.product.trim(),
    quantity: data.quantity,
    entry_type: data.entry_type,
    entry_price: data.entry_price,
    budget: data.budget || null,
    stop_loss: data.stop_loss || null,
    take_profit: data.take_profit || null,
    strategy: data.strategy.trim() || null,
    rationale: data.rationale.trim() || null,
    max_hold_minutes: data.max_hold_minutes ? Number(data.max_hold_minutes) : null,
  }, event.submitter || paperForm.querySelector('[type="submit"]'),
  result => `Paper order #${result.id} submitted. ${usd(result.reserved_usd)} reserved.`);
});
paperOrders.addEventListener('click', event => {
  const button = event.target.closest('[data-paper-action]');
  if (!button) return;
  const action = button.dataset.paperAction;
  submitPaperAction({action, id: Number(button.dataset.paperId)}, button,
    result => action === 'cancel' ? `Paper order #${result.id} cancelled.` : `Market close queued for paper position #${result.id}.`);
});
window.addEventListener('paper-updated', refreshPaper);
window.addEventListener('workspace-shown', refreshPaper);
setInterval(() => { if (!paperBusy) refreshPaper(); }, 10000);
syncPaperEntry();
refreshPaper();
