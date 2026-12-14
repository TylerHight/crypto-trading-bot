const watchlistRoot = document.querySelector('#watchlist');
let watchlistRequestId = 0;

function watchNode(tag, className, value) {
  const node = document.createElement(tag);
  node.className = className;
  node.textContent = value;
  return node;
}

function preferredKrakenMarket(pairs) {
  if (!Array.isArray(pairs)) return null;
  const valid = pairs.filter(pair => typeof pair === 'string' && /^[A-Z0-9]+\/[A-Z0-9]+$/.test(pair));
  const pair = valid.find(value => value.endsWith('/USD')) || valid.find(value => value.endsWith('/USDC')) || valid[0];
  if (!pair) return null;
  const [base, quote] = pair.split('/');
  const displayBase = ({XBT: 'BTC', XDG: 'DOGE'})[base] || base;
  return `${displayBase}-${quote}`;
}

async function refreshWatchlist() {
  const requestId = ++watchlistRequestId;
  try {
    const response = await fetch('/api/watchlist');
    if (!response.ok) throw new Error('Unable to load the watchlist.');
    const data = await response.json();
    if (requestId !== watchlistRequestId) return;
    const list = data.watchlist;
    if (!list || !list.items.length) {
      watchlistRoot.replaceChildren(watchNode('div', 'empty', 'No watchlist yet. Ask the assistant to research crypto and update the top 10.'));
      return;
    }
    const meta = watchNode('div', 'watchlist-meta', `Updated ${new Date(list.updated_at * 1000).toLocaleString()} · ${list.items.length} candidates\n${list.methodology}`);
    meta.style.whiteSpace = 'pre-line';
    const items = watchNode('ol', 'watchlist-items', '');
    list.items.forEach((item, index) => {
      const row = watchNode('li', 'watchlist-item', '');
      const detail = watchNode('div', '', '');
      const product = preferredKrakenMarket(item.kraken_pairs);
      const title = watchNode('button', 'watchlist-title market-link', `${item.name} (${item.symbol})`);
      title.type = 'button';
      title.disabled = !product;
      if (product) {
        title.setAttribute('aria-label', `Show ${product} in price history`);
        title.title = `Show ${product} in price history`;
        title.addEventListener('click', () => window.dispatchEvent(new CustomEvent('select-market', {detail: {product}})));
      } else {
        title.title = 'No matching Kraken spot market available for the chart';
      }
      detail.append(title);
      const pairs = item.kraken_pairs.length ? `Kraken symbol matches: ${item.kraken_pairs.join(', ')}` : 'No Kraken spot symbol match found';
      detail.append(watchNode('div', 'watchlist-pairs', pairs), watchNode('p', '', `Why watch: ${item.thesis}`), watchNode('p', '', `Risk: ${item.risk}`));
      const links = watchNode('div', 'watchlist-links', '');
      item.sources.forEach((source, i) => {
        try {
          const url = new URL(source);
          if (!['http:', 'https:'].includes(url.protocol)) return;
          const link = watchNode('a', '', `Source ${i + 1} ↗`);
          link.href = url.href; link.target = '_blank'; link.rel = 'noopener noreferrer'; links.append(link);
        } catch { /* Ignore invalid stored links. */ }
      });
      if (!item.sources.length) links.append(watchNode('span', 'watchlist-pairs', 'No linked source supplied'));
      detail.append(links);
      row.append(watchNode('span', 'watchlist-number', String(index + 1).padStart(2, '0')), detail);
      items.append(row);
    });
    watchlistRoot.replaceChildren(meta, items);
  } catch {
    if (requestId === watchlistRequestId) watchlistRoot.replaceChildren(watchNode('div', 'empty error', 'Could not load the watchlist.'));
  }
}

window.addEventListener('watchlist-updated', refreshWatchlist);
document.addEventListener('visibilitychange', () => { if (!document.hidden) refreshWatchlist(); });
refreshWatchlist();
