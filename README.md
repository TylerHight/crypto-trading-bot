# Crypto trading assistant

The app uses Kraken public spot-market data for its chart and assistant. Exchange support and product availability depend on your location and account. The integration is read-only.

## Try a public price

With Python 3 installed, run in PowerShell:

```powershell
python app.py
```

Open http://127.0.0.1:8000 to look up prices in the browser. The server runs locally; press Ctrl+C to stop it. You can also use the command line:

```powershell
python price.py
python price.py ETH-USD
```

The separate command-line `price.py` utility still calls Coinbase directly. The web app uses Kraken. Neither public market-data path needs an exchange API key. The reported price is market data, not a guaranteed execution price.

The web interface shows 1-hour, 24-hour, and 7-day price history using Kraken candle closing prices. It stores recent responses in `market_data.sqlite3`, created locally and excluded from Git. Product snapshots are reused for 15 seconds and candle windows for 60 seconds; the interface shows when each was fetched. An expired entry is refreshed on the next request, so stored data is not automatically updated in the background. The command-line lookup always requests a fresh product response. Candle data may have gaps and the current candle can change.

## Analysis database

`market_data.sqlite3` is a local SQLite database. On startup the app creates these tables and seeds the analysis tables from any usable responses already in the cache:

| Table | Contents |
| --- | --- |
| `price_snapshots`, `candles` | Previously saved Coinbase quotes and OHLCV candles. |
| `kraken_snapshots`, `kraken_candles` | Kraken quotes and OHLCV candles fetched by the app. |
| `market_cache` | Recent API responses used to reduce repeat requests. |
| `schema_migrations` | Tracks the one-time cache migration. |
| `conversations`, `chat_messages` | Saved assistant conversations and completed message exchanges. |
| `app_settings` | Locally saved assistant prompt preferences. |
| `price_alerts`, `alert_events` | Local monitor configurations, current status, and trigger history. |
| `watchlist_history`, `watchlist_history_items` | Timestamped ranked watchlist snapshots, including methodology, sources, risks, and Kraken symbol matches. |
| `alert_history` | Alert configuration snapshots when a monitor is created, edited, cancelled, or triggered. |
| `paper_orders`, `paper_order_events` | Simulated order parameters, optional strategy and rationale, and timestamped state changes. |
| `paper_fills`, `paper_fill_context` | Simulated executions, fees, and the ticker price and remaining order-book depth used for each new fill. |
| `paper_cash_adjustments` | Practice-wallet cash changes, separate from trade fills. |
| `alert_email_outbox` | Email delivery queue and delivery attempts for alerts triggered after email notifications are enabled. |
| `paper_email_outbox` | Delivery attempts for alert-driven paper orders and paper fills. |

Timestamps are Unix seconds in UTC; candle price and volume values are stored as text to preserve exchange precision. Collection occurs only when the web app or assistant requests market data. Old cache entries contain only the latest cached response per key, so the migration cannot recover observations already replaced or expired data that was never fetched. The CLI price command does not save data. Stored candle ranges may contain gaps, and the latest candle may be incomplete. The assistant can list available stored series and query up to 200 rows per request using read-only, parameterized tools; it does not have arbitrary SQL access.

The assistant can page through paper order, fill, and event history. Paper orders may include an optional strategy name and rationale. Fill context records the displayed depth remaining at the time that simulated fill was evaluated, so prior simulated fills in the same polling cycle can reduce it. Existing orders receive a baseline event when upgraded. Their earlier state changes and fill-time market data cannot be recovered.

## Market assistant setup

The chat panel uses eligible ChatGPT plan allowance and can look up Kraken prices and history. Install the dependencies and start the app:

```powershell
python -m pip install -r requirements.txt
python app.py
```

Open the assistant, select **Settings**, and choose **Continue with ChatGPT**. Sign in and authorize ChatGPT plan usage, then select an available model in the Chat tab. The model list comes from your account. Usage counts against your existing plan allowance; review limits in [ChatGPT usage settings](https://chatgpt.com/settings/usage). This local personal-project integration uses OpenAI's [Sign in with ChatGPT preview](https://developers.openai.com/siwc/token-sharing-open-source); availability depends on account eligibility. It is not an API-key connection.

The app stores authorization credentials in the operating system credential store using Python keyring; they never go into the database or browser storage. Disconnect in Settings to clear local tokens and attempt remote revocation. Chat messages are stored in the local SQLite database and can be reopened from the History menu. Your message is saved before the model runs, even if the request fails; a reply is saved when it completes. Messages lost before this change cannot be recovered after the page is refreshed. Chat messages and requested market data are sent to OpenAI; only recent conversation context is sent on each request. Requests use `store=False` and streaming as required by the preview.

The last selected market and chart window are saved locally and restored on startup. The chart then requests current Kraken data, using a short-lived cache when available; it does not currently fall back to stale saved candles if Kraken is unreachable. The watchlist restores its latest saved version and changes only when the assistant updates it. Each update also saves a historical snapshot. Alert creation, edits, cancellations, and triggers save their parameters and rationale as historical records. The assistant can query both histories by time, and alert history by pair or alert ID. On migration, existing current watchlists and alerts are saved as `baseline` records; overwritten versions cannot be recovered. Baseline `recorded_at` is the migration time, not the original change time. The model list and account status are obtained from ChatGPT, with the last selected model restored when it remains available. The prompt is loaded from SQLite when its tab is opened.

You can inspect `market_data.sqlite3` using [DB Browser for SQLite](https://sqlitebrowser.org/) or another SQLite client. In DB Browser, choose **Open Database**, select the file in this project, and use **Browse Data** to inspect tables. Chat messages are stored unencrypted, so keep the file private. The database stores retrieved snapshots and candles, research watchlist history, alert history, prompts, conversations, and view preferences; it is not a complete market feed or a log of all assistant tool calls and news sources.

The assistant's **Prompt** tab lets you save or restore default instructions. The saved prompt is stored in SQLite and sent to OpenAI with each request alongside the app's core instructions. It applies to all conversations starting with the next message; an empty prompt removes the extra preferences.

The assistant can search the web (subject to the selected model and ChatGPT account's access), screen Kraken's full online spot-pair catalog, and update the on-page research watchlist. Ask, for example: “Research crypto opportunities, screen Kraken markets, and update the top 10 widget with sources and risks.” The screen processes all available Kraken spot pairs; search and pagination control what is returned to the model. Web research can identify assets outside Kraken, but neither source covers all crypto. Kraken matches in the widget are based on symbols, not verified asset identity or account eligibility. The widget saves the latest list, methodology, sources, and timestamps locally in `app_settings` and updates when the assistant uses its watchlist tool. Kraken listings may differ by region.

The assistant can create local one-shot price monitors when explicitly requested. Monitors use Kraken's closed one-minute candles, persist in SQLite, and run only while the app server is running. The hold timer starts after creation, edits, application restart, or a Kraken data outage. Missing candles or no-trade intervals prevent confirmation. Browser notifications require permission and an open app tab; triggered events remain visible in the app. The rule options include price hold only, latest 15-minute total traded volume above the mean of the previous four 15-minute blocks, latest close above its close 15 minutes earlier, BTC-USD close above its close 60 minutes earlier, or combinations of those checks. These are simple numeric proxies, not buyer-only volume or proof of momentum or broad-market recovery. Events do not place orders or create alerts in Kraken. The assistant cannot access exchange accounts or execute orders. Its stored-data query tools distinguish Kraken and older Coinbase data.

The assistant can cancel a specific active monitor when explicitly requested. Triggered alerts can be moved out of the alert list with **Move to history**; their history and any queued email are retained. Hidden triggers are removed from the recent-triggers display.

Paper buys can specify a maximum holding time in minutes. The timer starts when the buy fills, not when the order is submitted. When it expires, the app queues a simulated market exit, which remains pending until fresh market data and sufficient displayed depth are available. The timer uses elapsed wall-clock time and is checked when the server runs, including after a restart. Existing orders without a holding time have no time exit. Pending buy orders do not expire automatically.

New alert triggers automatically queue an assistant review and, when the assistant can choose valid parameters, one linked paper buy with stop-loss and take-profit. The assistant is instructed to research the alert and use a relatively high-risk approach. This consumes the selected ChatGPT model's plan usage and runs only while the app server is running. The Alerts page shows each review, its conversation, and any linked order, and allows automation to be paused or failed reviews retried. Alerts triggered while paused are not queued. A queued review can finish after pausing if it was already running. Reviews require a selected model and a working ChatGPT connection. Previously triggered alerts are not replayed when this feature is installed.

In Alerts, open **Email notifications** to enable Gmail delivery. Create a Gmail app password (Google requires 2-Step Verification), enter it in the app, and send a test. The app password is stored in the operating system credential store, not the database. The recipient and delivery log are stored locally. The server must be running for monitors and email delivery; only alerts triggered after email is enabled are queued. Failed messages retry up to five times and can be manually requeued. Disabling pauses pending messages, which retain their original recipients and resume when re-enabled. A sent status means Gmail accepted the message, not that it reached the inbox. A crash after Gmail accepts a message but before the local status is saved can cause a duplicate retry. Google may impose sending limits and revoke app passwords after an account password change.

While email notifications are enabled, alert-driven paper orders and every paper buy or sell fill create separate queued emails. Each message reports the estimated portfolio value at email delivery time, or states when fresh position prices are unavailable. Past events are not emailed retroactively.

## Selected endpoints

All endpoints below use `https://api.coinbase.com` and are read-only.

| Purpose | Endpoint | Access | Initial use |
| --- | --- | --- | --- |
| Product price | `GET /api/v3/brokerage/market/products/{product_id}` | Public | Look up a pair such as `BTC-USD`. |
| Price history | `GET /api/v3/brokerage/market/products/{product_id}/candles` | Public | Retrieve historical price candles. |
| Balances | `GET /api/v3/brokerage/accounts` | API key with view permission | List available balances and holds. Follow the cursor when `has_next` is true. |
| Open orders | `GET /api/v3/brokerage/orders/historical/batch?order_status=OPEN` | API key with view permission | List open orders. Follow the response cursor when more pages are available. |

References: [Get Public Product](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/rest-api/public/get-public-product), [List Accounts](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/rest-api/accounts/list-accounts), [List Orders](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/rest-api/orders/list-orders), and [Advanced Trade endpoints and permissions](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/rest-api).

## Account access for the next stage

Create a Coinbase Developer Platform API key for the account or portfolio you intend to query, with **view** permission only. Do not enable trade or transfer permissions. Keep the key and private key out of source control and do not paste them into chat. Coinbase's [authentication guide](https://docs.cdp.coinbase.com/coinbase-app/authentication-authorization/api-key-authentication) explains key creation and request authentication.

Public price and candle history are the implemented exchange calls. Balances and open orders are planned for a later stage; no Coinbase credentials are needed yet. The official [Coinbase Python SDK](https://github.com/coinbase/coinbase-advanced-py) can handle authenticated requests when those endpoints are implemented.
