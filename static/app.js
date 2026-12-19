const form = document.querySelector('#lookup-form');
const input = document.querySelector('#product');
const result = document.querySelector('#result');
let requestId = 0;
let historyRequestId = 0;
let currentProduct = '';
let currentWindow = '24h';
let viewRevision = 0;
let viewSave = Promise.resolve();
let selectedAlert = null;
let selectedPaperOrder = null;
let paperChartAnchor = null;
let paperSelectionRevision = 0;
let paperRefreshRequest = 0;
const history = document.querySelector('#history');
const marketViewStatus = document.querySelector('#market-view-status');

function showWorkspace() {
  const hash = location.hash.slice(1);
  const page = ['markets', 'alerts', 'paper'].includes(hash) ? hash : 'markets';
  document.querySelectorAll('[data-workspace]').forEach(panel => {
    panel.hidden = panel.id !== 'workspace-' + page;
  });
  document.querySelectorAll('.workspace-nav a').forEach(link => {
    if (link.hash === '#' + page) link.setAttribute('aria-current', 'page');
    else link.removeAttribute('aria-current');
  });
  window.dispatchEvent(new CustomEvent('workspace-shown', {detail: page}));
}

window.addEventListener('hashchange', showWorkspace);
showWorkspace();

async function viewRequest(body) {
  const response = await fetch('/api/view-settings', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  if (!response.ok) throw new Error('Unable to save market view.');
  return response.json();
}

function saveView() {
  if (!currentProduct) return;
  const selection = {action: 'save', product: currentProduct, window: currentWindow};
  viewSave = viewSave.catch(() => {}).then(() => viewRequest(selection)).then(() => { marketViewStatus.textContent = ''; }).catch(() => { marketViewStatus.textContent = 'Could not save the selected market view.'; });
}

function element(tag, className, text) {
  const node = document.createElement(tag);
  node.className = className;
  node.textContent = text;
  return node;
}

function setWidgetOpen(button, open) {
  document.getElementById(button.getAttribute('aria-controls')).hidden = !open;
  button.setAttribute('aria-expanded', String(open));
  button.textContent = open ? 'Collapse' : 'Expand';
}

document.querySelectorAll('.collapse-button').forEach(button => {
  button.addEventListener('click', () => setWidgetOpen(button, button.getAttribute('aria-expanded') !== 'true'));
});

window.addEventListener('select-market', event => {
  const product = event.detail && event.detail.product;
  if (typeof product !== 'string' || !/^[A-Z0-9]+-[A-Z0-9]+$/.test(product)) return;
  const alert = event.detail.alert;
  selectedAlert = alert && alert.product === product && Number.isFinite(Number(alert.threshold)) && Number(alert.threshold) > 0 ? alert : null;
  const order = event.detail.paperOrder;
  selectedPaperOrder = order && order.product === product && Number.isInteger(order.id) ? order : null;
  paperChartAnchor = selectedPaperOrder && selectedPaperOrder.status === 'closed' && Number(selectedPaperOrder.exit_fill_at) > 0 ? Number(selectedPaperOrder.exit_fill_at) : null;
  paperSelectionRevision++;
  setWidgetOpen(document.querySelector('[aria-controls="market-history-content"]'), true);
  if (document.querySelector('#workspace-markets').hidden) {
    window.history.pushState(null, '', '#markets');
    showWorkspace();
  }
  viewRevision++;
  lookup(product);
  if (selectedPaperOrder) refreshSelectedPaperOrder();
  const target = document.querySelector('#market-history');
  const reduceMotion = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  target.scrollIntoView({behavior: reduceMotion ? 'auto' : 'smooth', block: 'start'});
  document.querySelector('#market-history-title').focus({preventScroll: true});
});

async function refreshSelectedPaperOrder() {
  if (!selectedPaperOrder) return;
  const revision = paperSelectionRevision;
  const request = ++paperRefreshRequest;
  try {
    const response = await fetch('/api/paper');
    if (!response.ok) throw new Error('Unable to refresh paper order');
    const data = await response.json();
    if (revision !== paperSelectionRevision || request !== paperRefreshRequest || !selectedPaperOrder) return;
    const updated = [...data.positions, ...data.orders, ...data.recent_orders].find(order => order.id === selectedPaperOrder.id);
    if (!updated) {
      selectedPaperOrder = {...selectedPaperOrder, unavailable: true};
    } else {
      selectedPaperOrder = updated;
    }
    if (currentProduct) loadHistory();
  } catch {
    if (revision === paperSelectionRevision && request === paperRefreshRequest && selectedPaperOrder) {
      selectedPaperOrder = {...selectedPaperOrder, unavailable: true};
      if (currentProduct) loadHistory();
    }
  }
}
window.addEventListener('paper-updated', refreshSelectedPaperOrder);
setInterval(() => { if (selectedPaperOrder && !document.hidden) refreshSelectedPaperOrder(); }, 10000);

window.addEventListener('alert-rules-refreshed', event => {
  if (!selectedAlert || selectedAlert.historical || !Array.isArray(event.detail)) return;
  const updated = event.detail.find(rule => rule.id === selectedAlert.id);
  const next = updated && updated.product === selectedAlert.product ? updated : null;
  if (JSON.stringify(next) !== JSON.stringify(selectedAlert)) {
    selectedAlert = next;
    if (currentProduct) loadHistory();
  }
});

function display(data) {
  result.replaceChildren();
  const price = Number(data.price);
  const formatted = Number.isFinite(price) ? new Intl.NumberFormat('en-US', {maximumFractionDigits: 8}).format(price) : data.price;
  const quote = element('div', 'quote', '');
  quote.append(element('div', 'quote-label', `${data.product_id} · KRAKEN LATEST QUOTE`), element('div', 'quote-value', `${formatted} ${data.quote_currency_id}`), element('div', 'quote-time', `Fetched ${new Date(data.fetched_at * 1000).toLocaleString()}${data.cached ? ' · cached' : ''}`));
  result.append(quote);
}

async function lookup(product) {
  const id = ++requestId;
  ++historyRequestId;
  currentProduct = '';
  history.replaceChildren(element('div', 'empty', 'Waiting for market lookup…'));
  input.value = product.trim().toUpperCase();
  result.setAttribute('aria-busy', 'true');
  result.replaceChildren(element('div', 'empty', 'Fetching market data…'));
  try {
    const response = await fetch(`/api/product?product=${encodeURIComponent(input.value)}`);
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Unable to retrieve this market.');
    if (id === requestId) { display(data); currentProduct = data.product_id; saveView(); loadHistory(); }
  } catch (error) {
    if (id === requestId) { result.replaceChildren(element('div', 'empty error', error.message || 'Something went wrong. Please try again.')); history.replaceChildren(); history.setAttribute('aria-busy', 'false'); }
  } finally {
    if (id === requestId) result.setAttribute('aria-busy', 'false');
  }
}

async function loadHistory() {
  if (!currentProduct) return;
  const id = ++historyRequestId;
  history.setAttribute('aria-busy', 'true');
  history.replaceChildren(element('div', 'empty', 'Fetching price history…'));
  try {
    const triggerTime = selectedAlert && Number(selectedAlert.triggeredAt) > 0 ? Number(selectedAlert.triggeredAt) : null;
    const anchorTime = triggerTime === null ? paperChartAnchor : triggerTime;
    const around = anchorTime === null ? '' : `&around=${encodeURIComponent(anchorTime)}`;
    const response = await fetch(`/api/history?product=${encodeURIComponent(currentProduct)}&window=${currentWindow}${around}`);
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Unable to retrieve price history.');
    if (id !== historyRequestId) return;
    const points = data.candles.filter(c => c.start != null && c.close != null && c.start !== '' && c.close !== '').map(c => ({time: Number(c.start), price: Number(c.close)})).filter(p => Number.isFinite(p.time) && Number.isFinite(p.price));
    if (points.length < 2) { history.replaceChildren(element('div', 'empty', 'Not enough historical data for this window.')); return; }
    const min = Math.min(...points.map(p => p.price)), max = Math.max(...points.map(p => p.price));
    const intervals = {'ONE_MINUTE': 60, 'FIVE_MINUTE': 300, 'ONE_HOUR': 3600};
    const first = anchorTime === null ? points[0].time : Math.min(points[0].time, anchorTime), last = anchorTime === null ? points[points.length - 1].time + intervals[data.granularity] : Math.max(points[points.length - 1].time + intervals[data.granularity], anchorTime);
    const alert = selectedAlert && selectedAlert.product === data.product_id ? selectedAlert : null;
    const paperOrder = selectedPaperOrder && selectedPaperOrder.product === data.product_id ? selectedPaperOrder : null;
    const paperLevels = paperOrder ? [
      {label: paperOrder.entry_type === 'limit' ? 'Buy limit' : 'Buy stop trigger', value: paperOrder.entry_price, type: 'entry'},
      {label: 'Stop-loss', value: paperOrder.stop_loss, type: 'stop'},
      {label: 'Take-profit', value: paperOrder.take_profit, type: 'profit'},
    ].filter(level => level.value !== null && level.value !== undefined && Number.isFinite(Number(level.value)) && Number(level.value) > 0) : [];
    const lower = Math.min(min, ...paperLevels.map(level => Number(level.value)));
    const upper = Math.max(max, ...paperLevels.map(level => Number(level.value)));
    const span = upper - lower || Math.abs(upper) * 0.01 || 1;
    const floor = Math.max(0, lower - span * 0.08), ceiling = upper + span * 0.08;
    const alertPrice = alert ? Number(alert.threshold) : null;
    const holdMinutes = alert ? Number(alert.holdMinutes) : 0;
    const holdStart = Number.isFinite(holdMinutes) && holdMinutes > 0 ? (triggerTime === null ? last : triggerTime) - holdMinutes * 60 : null;
    const x = p => (p.time - first) / (last - first || 1) * 1000;
    const y = p => 250 - (p.price - floor) / (ceiling - floor) * 250;
    const formatPrice = value => new Intl.NumberFormat(undefined, {maximumFractionDigits: 8}).format(value);
    const formatTime = value => new Date(value * 1000).toLocaleString([], data.window === '7d' ? {month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit'} : {hour: 'numeric', minute: '2-digit'});
    const chart = element('div', 'chart-layout', '');
    const axis = element('div', 'chart-axis', '');
    [ceiling, (ceiling + floor) / 2, floor].forEach(value => axis.append(element('span', '', formatPrice(value))));
    const plot = element('div', 'chart-plot', '');
    const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('viewBox', '0 0 1000 250');
    svg.setAttribute('preserveAspectRatio', 'none');
    svg.setAttribute('role', 'img');
    svg.setAttribute('aria-label', `${data.product_id} candle closing prices for ${data.window}; low ${formatPrice(min)}, high ${formatPrice(max)}.${alert ? ` Alert threshold ${formatPrice(alertPrice)}.` : ''}${holdStart !== null ? ` The ${holdMinutes}-minute hold interval ends at the latest displayed candle timestamp; it does not show alert progress.` : ''} Use the slider below to inspect values.`);
    const ns = 'http://www.w3.org/2000/svg';
    [0, 125, 250].forEach(pos => { const grid = document.createElementNS(ns, 'line'); grid.setAttribute('x1', '0'); grid.setAttribute('x2', '1000'); grid.setAttribute('y1', pos); grid.setAttribute('y2', pos); grid.setAttribute('class', 'chart-grid'); grid.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(grid); });
    if (holdStart !== null) {
      const holdX = x({time: Math.max(first, holdStart)});
      if (holdStart >= first) {
        const holdLine = document.createElementNS(ns, 'line');
        holdLine.setAttribute('x1', holdX); holdLine.setAttribute('x2', holdX); holdLine.setAttribute('y1', '0'); holdLine.setAttribute('y2', '250');
        holdLine.setAttribute('class', 'chart-hold-line'); holdLine.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(holdLine);
      }
    }
    if (alert) {
      const alertLine = document.createElementNS(ns, 'line');
      const position = Math.max(0, Math.min(250, y({price: alertPrice})));
      alertLine.setAttribute('x1', '0'); alertLine.setAttribute('x2', '1000'); alertLine.setAttribute('y1', position); alertLine.setAttribute('y2', position);
      alertLine.setAttribute('class', 'chart-alert-line'); alertLine.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(alertLine);
    }
    if (triggerTime !== null) {
      const triggerLine = document.createElementNS(ns, 'line');
      triggerLine.setAttribute('x1', x({time: triggerTime})); triggerLine.setAttribute('x2', x({time: triggerTime}));
      triggerLine.setAttribute('y1', '0'); triggerLine.setAttribute('y2', '250');
      triggerLine.setAttribute('class', 'chart-trigger-line'); triggerLine.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(triggerLine);
    }
    for (const level of paperLevels) {
      const price = Number(level.value);
      if (price < floor || price > ceiling) continue;
      const line = document.createElementNS(ns, 'line');
      const position = y({price});
      line.setAttribute('x1', '0'); line.setAttribute('x2', '1000'); line.setAttribute('y1', position); line.setAttribute('y2', position);
      line.setAttribute('class', `chart-paper-line chart-paper-${level.type}`);
      line.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(line);
    }
    const fills = paperOrder ? [
      {label: 'Buy filled', time: paperOrder.entry_fill_at, price: paperOrder.entry_fill_price, type: 'buy'},
      {label: 'Sell filled', time: paperOrder.exit_fill_at, price: paperOrder.exit_fill_price, type: 'sell'},
    ].filter(fill => Number(fill.time) > 0 && Number.isFinite(Number(fill.time))) : [];
    fills.forEach(fill => {
      if (fill.time < first || fill.time > last) return;
      const line = document.createElementNS(ns, 'line');
      line.setAttribute('x1', x({time: fill.time})); line.setAttribute('x2', x({time: fill.time}));
      line.setAttribute('y1', '0'); line.setAttribute('y2', '250');
      line.setAttribute('class', `chart-fill-line chart-fill-${fill.type}`);
      line.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(line);
    });
    const line = document.createElementNS(ns, 'path');
    line.setAttribute('d', points.map((p, i) => `${i === 0 || p.time - points[i - 1].time > intervals[data.granularity] * 1.5 ? 'M' : 'L'}${x(p)},${y(p)}`).join(' '));
    line.setAttribute('class', 'chart-line'); line.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(line);
    const cross = document.createElementNS(ns, 'line'); cross.setAttribute('class', 'chart-cross'); cross.setAttribute('y1', '0'); cross.setAttribute('y2', '250'); cross.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(cross);
    const marker = document.createElementNS(ns, 'circle'); marker.setAttribute('class', 'chart-marker'); marker.setAttribute('r', '5'); marker.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(marker);
    const readout = element('div', 'chart-readout', '');
    const slider = document.createElement('input'); slider.type = 'range'; slider.min = '0'; slider.max = String(points.length - 1); slider.step = '1'; slider.value = slider.max; slider.className = 'chart-slider'; slider.setAttribute('aria-label', 'Inspect candle closing price');
    function selectPoint(index) {
      const p = points[index]; slider.value = String(index);
      readout.textContent = `Candle close: ${formatPrice(p.price)} ${data.product_id.split('-')[1]} · ${new Date(p.time * 1000).toLocaleString()}${index === points.length - 1 ? ' · most recent candle' : ''}`;
      slider.setAttribute('aria-valuetext', readout.textContent);
      cross.setAttribute('x1', x(p)); cross.setAttribute('x2', x(p)); marker.setAttribute('cx', x(p)); marker.setAttribute('cy', y(p));
    }
    slider.addEventListener('input', () => selectPoint(Number(slider.value)));
    svg.addEventListener('pointermove', event => { const bounds = svg.getBoundingClientRect(); const t = first + Math.max(0, Math.min(1, (event.clientX - bounds.left) / bounds.width)) * (last - first); let nearest = 0; points.forEach((point, i) => { if (Math.abs(point.time - t) < Math.abs(points[nearest].time - t)) nearest = i; }); selectPoint(nearest); });
    const initialPoint = anchorTime === null ? points.length - 1 : points.reduce((best, point, index) => Math.abs(point.time - anchorTime) < Math.abs(points[best].time - anchorTime) ? index : best, 0);
    selectPoint(initialPoint);
    plot.append(svg); chart.append(axis, plot);
    const dates = element('div', 'chart-dates', ''); [first, (first + last) / 2, last].forEach(value => dates.append(element('span', '', formatTime(value))));
    const freshness = element('div', 'history-meta', `Fetched ${new Date(data.fetched_at * 1000).toLocaleTimeString()}${data.cached ? ' · cached' : ''} · ${data.granularity.toLowerCase().replaceAll('_', ' ')} candles`);
    const content = [readout];
    if (paperOrder) {
      const box = element('div', 'chart-paper-details', '');
      const status = paperOrder.unavailable ? 'Status unavailable' : paperOrder.status === 'open' && paperOrder.exit_reason ? 'Exit queued' : paperOrder.status.replaceAll('_', ' ');
      box.append(element('strong', '', `Paper order #${paperOrder.id} · ${status}`));
      const money = value => new Intl.NumberFormat(undefined, {style: 'currency', currency: 'USD'}).format(Number(value));
      let valueText;
      if (paperOrder.unavailable) valueText = 'Current order details unavailable. Reopen the order from Paper Trading.';
      else if (['pending', 'entry_triggered'].includes(paperOrder.status)) valueText = `Not yet bought · ${paperOrder.quantity} units · ${money(paperOrder.budget)} reserved`;
      else if (paperOrder.status === 'open') {
        const mark = paperOrder.mark;
        const fresh = mark && Number.isFinite(Number(mark.bid)) && Date.now() / 1000 - mark.observed_at <= 45 && Date.now() / 1000 >= mark.observed_at;
        valueText = fresh && paperOrder.cost_basis != null && paperOrder.estimated_pnl != null
          ? `${paperOrder.quantity} units · Estimated sale value after fees ${money(Number(paperOrder.cost_basis) + Number(paperOrder.estimated_pnl))} · Bid updated ${new Date(mark.observed_at * 1000).toLocaleTimeString()}`
          : `${paperOrder.quantity} units · Current position value unavailable (no fresh bid)`;
      } else valueText = `No open position · ${paperOrder.quantity} units · ${status}`;
      box.append(element('p', '', valueText));
      if (!paperOrder.entry_fill_at) box.append(element('p', '', 'Buy has not filled; position has not opened.'));
      fills.forEach(fill => {
        const inRange = fill.time >= first && fill.time <= last;
        const row = element('p', `chart-fill-label chart-fill-label-${fill.type}`, `${fill.label}: ${new Date(fill.time * 1000).toLocaleString()}${fill.price ? ` · ${formatPrice(Number(fill.price))} USD` : ''}${inRange ? '' : ' · outside chart range'}`);
        if (!inRange) {
          const button = element('button', 'market-link chart-fill-view', 'View on chart');
          button.type = 'button';
          button.addEventListener('click', () => { paperChartAnchor = Number(fill.time); loadHistory(); });
          row.append(document.createTextNode(' · '), button);
        }
        box.append(row);
      });
      if (paperOrder.entry_fill_at && !paperOrder.exit_fill_at && paperOrder.status === 'open') box.append(element('p', '', 'Position is still open.'));
      if (paperChartAnchor !== null) {
        const latest = element('button', 'alert-button', 'Return to latest prices'); latest.type = 'button';
        latest.addEventListener('click', () => { paperChartAnchor = null; loadHistory(); });
        box.append(latest);
      }
      if (paperOrder.max_hold_minutes) {
        const timeText = paperOrder.exit_at ? `Time exit: ${new Date(paperOrder.exit_at * 1000).toLocaleString()}` : `Max hold: ${paperOrder.max_hold_minutes} minutes after fill`;
        box.append(element('p', '', timeText));
      }
      const legend = element('div', 'chart-paper-legend', '');
      paperLevels.forEach(level => {
        const price = Number(level.value);
        const outside = price > ceiling ? ' · above chart' : price < floor ? ' · below chart' : '';
        legend.append(element('span', `chart-paper-key chart-paper-key-${level.type}`, `${level.label}: ${formatPrice(price)} USD${outside}`));
      });
      box.append(legend);
      if (!['pending', 'entry_triggered', 'open'].includes(paperOrder.status)) box.append(element('p', '', 'Historical levels; this order is no longer active.'));
      content.push(box);
    }
    if (alert) {
      const location = alertPrice > ceiling ? ' · above the visible range (shown at top edge)' : alertPrice < floor ? ' · below the visible range (shown at bottom edge)' : '';
      const description = alert.historical ? alert.message : `Above ${formatPrice(alertPrice)} ${data.product_id.split('-')[1]} for ${alert.holdMinutes} min · ${alert.confirmation} · ${alert.status.replaceAll('_', ' ')}`;
      content.push(element('div', 'chart-alert', `${alert.historical ? (alert.label || 'Triggered alert') : 'Selected alert'}: ${description}${location}`));
      if (triggerTime !== null) {
        const historicalNote = element('div', 'chart-hold-caption', `Triggered ${new Date(triggerTime * 1000).toLocaleString()} · solid vertical line marks the trigger time${holdStart !== null ? `; dashed vertical line marks the start of the ${holdMinutes}-minute hold` : ''}${holdStart !== null && holdStart < first ? ' (before the visible range)' : ''}.`);
        const latest = element('button', 'alert-button', 'Return to latest prices'); latest.type = 'button';
        latest.addEventListener('click', () => { selectedAlert = null; loadHistory(); });
        content.push(historicalNote, latest);
      } else if (holdStart !== null) content.push(element('div', 'chart-hold-caption', `${holdMinutes}-minute hold interval ending at the latest displayed candle timestamp${holdStart < first ? ' (start is before the visible range)' : '; vertical line marks its start'}. Illustration only, not alert progress.`));
    }
    history.replaceChildren(...content, chart, dates, slider, element('div', 'chart-hint', 'Move over the chart or use the slider to inspect a candle.'), freshness);
  } catch (error) {
    if (id === historyRequestId) {
      const message = element('div', 'empty error', error.message || 'Unable to retrieve price history.');
      if ((selectedAlert && Number(selectedAlert.triggeredAt) > 0) || paperChartAnchor !== null) {
        const latest = element('button', 'alert-button', 'Return to latest prices'); latest.type = 'button';
        latest.addEventListener('click', () => { selectedAlert = null; paperChartAnchor = null; loadHistory(); });
        history.replaceChildren(message, latest);
      } else history.replaceChildren(message);
    }
  } finally {
    if (id === historyRequestId) history.setAttribute('aria-busy', 'false');
  }
}

form.addEventListener('submit', event => { event.preventDefault(); selectedAlert = null; selectedPaperOrder = null; paperChartAnchor = null; paperSelectionRevision++; viewRevision++; lookup(input.value); });
document.querySelectorAll('[data-pair]').forEach(button => button.addEventListener('click', () => { selectedAlert = null; selectedPaperOrder = null; paperChartAnchor = null; paperSelectionRevision++; viewRevision++; lookup(button.dataset.pair); }));
document.querySelectorAll('[data-window]').forEach(button => button.addEventListener('click', () => {
  viewRevision++;
  currentWindow = button.dataset.window;
  document.querySelectorAll('[data-window]').forEach(item => { const selected = item === button; item.classList.toggle('selected', selected); item.setAttribute('aria-pressed', String(selected)); });
  saveView(); loadHistory();
}));
viewRequest({action: 'get'}).then(settings => {
  if (viewRevision !== 0) return;
  currentWindow = settings.window;
  document.querySelectorAll('[data-window]').forEach(item => { const selected = item.dataset.window === currentWindow; item.classList.toggle('selected', selected); item.setAttribute('aria-pressed', String(selected)); });
  lookup(settings.product);
}).catch(() => {
  if (viewRevision === 0) { marketViewStatus.textContent = 'Could not restore your last market view.'; lookup(input.value); }
});
