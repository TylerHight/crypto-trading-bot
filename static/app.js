const form = document.querySelector('#lookup-form');
const input = document.querySelector('#product');
const result = document.querySelector('#result');
let requestId = 0;
let historyRequestId = 0;
let currentProduct = '';
let currentWindow = '24h';
let viewRevision = 0;
let viewSave = Promise.resolve();
const history = document.querySelector('#history');
const marketViewStatus = document.querySelector('#market-view-status');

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
    const response = await fetch(`/api/history?product=${encodeURIComponent(currentProduct)}&window=${currentWindow}`);
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Unable to retrieve price history.');
    if (id !== historyRequestId) return;
    const points = data.candles.filter(c => c.start != null && c.close != null && c.start !== '' && c.close !== '').map(c => ({time: Number(c.start), price: Number(c.close)})).filter(p => Number.isFinite(p.time) && Number.isFinite(p.price));
    if (points.length < 2) { history.replaceChildren(element('div', 'empty', 'Not enough historical data for this window.')); return; }
    const min = Math.min(...points.map(p => p.price)), max = Math.max(...points.map(p => p.price));
    const first = points[0].time, last = points[points.length - 1].time;
    const span = max - min || Math.abs(max) * 0.01 || 1;
    const floor = min - span * 0.08, ceiling = max + span * 0.08;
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
    svg.setAttribute('aria-label', `${data.product_id} candle closing prices for ${data.window}; low ${formatPrice(min)}, high ${formatPrice(max)}. Use the slider below to inspect values.`);
    const ns = 'http://www.w3.org/2000/svg';
    [0, 125, 250].forEach(pos => { const grid = document.createElementNS(ns, 'line'); grid.setAttribute('x1', '0'); grid.setAttribute('x2', '1000'); grid.setAttribute('y1', pos); grid.setAttribute('y2', pos); grid.setAttribute('class', 'chart-grid'); grid.setAttribute('vector-effect', 'non-scaling-stroke'); svg.append(grid); });
    const intervals = {'ONE_MINUTE': 60, 'FIVE_MINUTE': 300, 'ONE_HOUR': 3600};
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
    selectPoint(points.length - 1);
    plot.append(svg); chart.append(axis, plot);
    const dates = element('div', 'chart-dates', ''); [first, (first + last) / 2, last].forEach(value => dates.append(element('span', '', formatTime(value))));
    const freshness = element('div', 'history-meta', `Fetched ${new Date(data.fetched_at * 1000).toLocaleTimeString()}${data.cached ? ' · cached' : ''} · ${data.granularity.toLowerCase().replaceAll('_', ' ')} candles`);
    history.replaceChildren(readout, chart, dates, slider, element('div', 'chart-hint', 'Move over the chart or use the slider to inspect a candle.'), freshness);
  } catch (error) {
    if (id === historyRequestId) history.replaceChildren(element('div', 'empty error', error.message || 'Unable to retrieve price history.'));
  } finally {
    if (id === historyRequestId) history.setAttribute('aria-busy', 'false');
  }
}

form.addEventListener('submit', event => { event.preventDefault(); viewRevision++; lookup(input.value); });
document.querySelectorAll('[data-pair]').forEach(button => button.addEventListener('click', () => { viewRevision++; lookup(button.dataset.pair); }));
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
