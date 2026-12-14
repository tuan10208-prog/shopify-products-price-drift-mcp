<p align="center">
  <img src="https://raw.githubusercontent.com/tuan10208-prog/shopify-products-price-drift-mcp/main/assets/icon.png" alt="Shopify Products, Prices & Inventory Scraper + Drift Monitor icon" width="96" height="96" />
</p>

# Shopify Products, Prices & Inventory Scraper + Drift Monitor (`aurelia-labs/shopify-products-price-drift-mcp`)

**Zero-Token Quick Try (1-Line Local MCP via `uvx` — no API token required):**

```bash
uvx --from git+https://github.com/tuan10208-prog/shopify-products-price-drift-mcp shopify-products-price-drift-mcp
```

One-click MCP Bundle: [`shopify-products-price-drift-mcp.mcpb`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/releases/download/v1.1.0/shopify-products-price-drift-mcp.mcpb) (SHA-256 verified in [`server.json`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/server.json)).

Extract **normalized Shopify products, Decimal-accurate prices, compare-at prices, and boolean stock availability** via pure HTTP (`<= 256MB` container RAM, zero browser overhead), and track **price/availability drift in batch mode (`onlyChanges`)** with crash-safe named KV snapshots — available both as a **100% free MIT local CLI / stdio MCP server** and an optional **Apify Pay-Per-Event & Multi-Tenant Standby `/mcp`** Actor.

---

## Honest Scope, Availability & Storefront Tiers

- **Boolean Availability Only (Never Inventory Quantities):** Every variant reports `available: bool` read strictly from `.get("available")` (or schema.org `InStock` / `OutOfStock` in JSON-LD). It **only reports availability (`available: true/false`), never inventory counts (`inventory_quantity` is never extracted or emitted)**.
- **No Unverified Coverage Claims:** Store catalog accessibility depends on each merchant's configuration, `robots.txt`, WAF rules, and opt-out status; no percentage of open stores is claimed or guaranteed.
- **3-Tier Pure-HTTP Engine:**
  - **Tier-1 (`/products.json?limit=250&page=K`):** Streams page-by-page, drops `body_html` by default, deletes parsed page buffers immediately (`RAM <= 96MB`), deduplicates by `product.id`, and sorts variants by `variant.id`. Never rehosts images.
  - **Tier-2 (`/sitemap_products_1.xml` -> `/products/{handle}.js` or JSON-LD):** Activated **only when Tier-1 returns HTTP 404**. Default `maxProducts` is `300` (hard-capped at `1,000`, `600s` run timeout), setting `truncated: true` when the cap or deadline is hit. Guards XML with a strict `<!DOCTYPE`/`<!ENTITY` XXE check and `35 MB` decompression cap.
  - **Tier-3 (Fail-Fast Zero-Charge Halt):** Halts quickly (total deliberate back-off is capped at **1.9 s**; a `Retry-After` that does not fit the budget halts immediately instead of sleeping) with **zero result events charged** and records diagnostics in `RUN_DIAGNOSTICS.json` on HTTP `403`/WAF, `robots.txt` Disallow (custom RFC 9309 matcher supporting `*` and `$`), domains in [`data/merchant_optout_domains.txt`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/data/merchant_optout_domains.txt), Hydrogen storefronts without a public catalog, or HTTP `429` after 2 retries.
- **Polite & SSRF-Pinned Networking:** Honest User-Agent (`AureliaShopifyMonitor/1.0 (+https://github.com/tuan10208-prog/shopify-products-price-drift-mcp)`), strict `<= 1 req/s/host` rate limiter respecting `Retry-After` inside that 1.9 s budget (`MAX_429_RETRIES=2`; without a header the back-off is `0.5 s`, then `1.0 s`), max 3 redirects restricted to the same registrable domain or `*.myshopify.com` with fresh public-IP DNS pinning per hop, blocking private/link-local/`169.254.169.254`/IPv4-mapped IPv6 addresses and non-HTTPS schemes (`file:`, `gopher:`).

- **Complete vs. Truncated Scans (never silently partial):** a Tier-1 scan counts as complete **only** when Shopify itself ends the catalog (empty or short page). Any failure on page 2+ (HTTP 5xx / 403 / 429, HTML or schema-changed JSON, network error, `/password`, robots disallow, run deadline, store ignoring `?page=`) or any hit of `maxProducts` returns `status: extracted` with `truncated: true` and an `incomplete_reason` such as `page_2:upstream_5xx`. Tier-2 flags `truncated` when a sitemap handle could not be fetched (`product_fetch_failed:N`). Truncated scans never produce `removed` events, never record a miss strike, and never create or overwrite a baseline.

---

## Batch Drift Monitor (`onlyChanges=true`) vs. Stateless Standby MCP

- **Batch Drift Mode (`onlyChanges=true`, batch only):**
  - Stores compact `variant_id -> (price, compare_at_price, available)` snapshots sharded at **5,000 variants per record** inside the user's named Key-Value Store (`shopify-drift-snapshots`).
  - Prices are normalized with `Decimal` (`compare_at_price: null` normalizes identically to `""`), and variants are flagged `removed` **only after 2 consecutive complete (untruncated) scans missing**. `removed` events carry IDs and prices only (no handle/title).
  - **Streaming & memory envelope:** drift compares **page by page** (each `/products.json` page is dropped right after it is compared; no product list is held). Only the baseline (`variant_id -> price, compare_at, available`), the set of variant ids seen, and compact change tuples are kept in RAM. Hard ceiling: **`60,000` variants per store** (`DRIFT_MAX_VARIANTS`): a stored baseline larger than that is refused (`baseline_exceeds_variant_cap`, nothing charged) and a scan that crosses it stops with `truncated: true`. Offline fixture measurements (`LOAD_TEST_RSS.json`, `scripts/load_test_drift.py`, 20,000 products x 3 variants): peak RSS `67 MB` with 0 % changes, `70 MB` with 10 %, **`89 MB` in the worst case where every variant changed**, all `<= 96 MB`.
  - **Baseline write policy:** a baseline is written **only after a complete scan** (`status: extracted`, `truncated: false`, no deadline, no charge-limit stop, within the variant cap). `baselineOnly=true` explicitly (re)records it; a plain full run (`onlyChanges=false`) only **seeds** a missing baseline and never overwrites an existing one, so drift that has not been delivered yet is not swallowed. Each store's diagnostics report `baseline_action` (`recorded` / `seeded` / `kept_existing` / `skipped_incomplete_scan` / `skipped_variant_cap`). Because capped scans (`maxProducts`) are incomplete, record baselines with `maxProducts` unset.
  - A scan that returns no product at all is skipped in drift mode (`empty_scan_skipped`, nothing charged, baseline untouched); a damaged baseline (missing shard) is reported as `baseline_corrupt` instead of being treated as a smaller baseline.
  - **Crash-Safe Commit Protocol:** Writes `pending_next` before billing, charges `store_snapshot_compared` + per-product `product_drift_detected` (with `variant_changes[]`), pushes delivered drift records, and promotes `baseline = old_baseline + only delivered changes`. If `pending_next` is found at startup, it promotes cleanly, returns `recovered_uncertain: true`, and charges nothing for that recovery run.
  - If no baseline exists yet, returns `no_baseline` and charges **zero result events**.
- **Stateless Multi-Tenant Standby MCP (`/mcp`):**
  - Exposes **only** `get_shopify_products` (`maxProducts` default `100`, capped at `250` per call).
  - Strictly stateless (never touches KV storage and rejects `onlyChanges`, `monitorKey`, `baselineOnly`, `snapshotStoreName`).
  - Charges `product_extracted` per `X-Actor-Request-ID` before delivering results.

---

## Pay-Per-Event (PPE) Pricing — Optional Cloud Hosting

> **Free MIT Local Edition vs. Optional Cloud:** Local **stdio MCP** (`python -m src.mcp_server`) and **local CLI** (`python -m src.main`) are **100% free and open-source under the [MIT License](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/LICENSE)** (zero credits). Hosted **Apify Store** execution ([`apify.com/aurelia-labs/shopify-products-price-drift-mcp`](https://apify.com/aurelia-labs/shopify-products-price-drift-mcp)) bills per event via [`.actor/pay_per_event.json`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/.actor/pay_per_event.json) (`PAY_PER_EVENT`, no `apify-default-dataset-item`):

| Event | Price (USD) | Role | When Billed |
|---|---:|---|---|
| `apify-actor-start` | `$0.00005` | Platform startup (batch) | Managed automatically by Apify on batch run start (never manually charged in code). |
| `product_extracted` | `$0.0008` (Free) / `$0.0007` (Bronze) / `$0.0006` (Silver) / `$0.0005` (Gold) | **Primary Event** | Per normalized product delivered in full batch mode (`onlyChanges=false`) or Standby `get_shopify_products`. |
| `store_snapshot_compared` | `$0.005` | Secondary Event (batch drift) | Per store compared against a valid baseline when `onlyChanges=true` (including 0-change comparisons). |
| `product_drift_detected` | `$0.0008` (Free) / `$0.0007` (Bronze) / `$0.0006` (Silver) / `$0.0005` (Gold) | Secondary Event (batch drift) | Per product-level drift event (containing `variant_changes[]`) when `onlyChanges=true`. |

> **Billing Transparency:** `no_baseline` and Tier-3 halts charge **zero result events** (`product_extracted`, `store_snapshot_compared`, `product_drift_detected`); platform startup fees (`apify-actor-start`) may still apply on batch runs.

---

## Open Benchmark (Real 0-Credit CLI & Streaming Memory Evidence)

Reproducible 0-credit CLI & load measurements from [`evidence/smoke_live.json`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/evidence/smoke_live.json) and [`LOAD_TEST_RSS.json`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/LOAD_TEST_RSS.json) (`<= 256 MB` container ceiling):

| Benchmark / Scenario | Scope | Elapsed | Peak RSS | Result |
|---|---|---:|---:|---|
| Live CLI (`scripts/smoke_live.py`, `2026-12-12T10:59:37Z`) | `www.allbirds.com` (`50` products, `tier1_products_json`) | 1.382s | 37.15 MB | `status=extracted`, `0` schema errors |
| Drift `0%` changed (`scripts/load_test_drift.py`) | `20,000` products × `3` (`60,000` variants) | 1.28s | 67.04 MB | `0` drift events, `<= 96 MB` |
| Drift `10%` changed (`scripts/load_test_drift.py`) | `20,000` products × `3` (`60,000` variants) | 1.32s | 69.58 MB | `2000` drift events, `<= 96 MB` |
| Drift `100%` worst case (`scripts/load_test_drift.py`) | `20,000` products × `3` (`60,000` variants) | 1.59s | 88.89 MB | `20000` drift events, `<= 96 MB` |
| Full seed baseline (`scripts/load_test_drift.py`) | `20,000` products × `3` (`60,000` variants) | 1.17s | 58.33 MB | `baseline_action=seeded` |
| Standby MCP (`scripts/load_test_standby.py`) | `4` concurrent workers (`400` products) | 0.134s | 41.7 MB | `all_succeeded=true` |

---

## 1-Click MCP & Local Setup

### Local JSON-RPC 2.0 Stdio MCP (`src/mcp_server.py`) — Free (MIT)

```json
{
  "mcpServers": {
    "shopify-products-price-drift": {
      "command": "python",
      "args": ["-m", "src.mcp_server"]
    }
  }
}
```

### Local CLI — Free (MIT, 0 credits)

```bash
# Full extraction
python -m src.main https://www.allbirds.com --max-products 50

# Local snapshot drift monitoring (0 credits)
python -m src.main https://www.allbirds.com --baseline --snapshot-dir ./snapshots
python -m src.main https://www.allbirds.com --only-changes --snapshot-dir ./snapshots
```

### Remote Streamable HTTP MCP (Multi-Tenant Apify Standby `/mcp`) — Optional Cloud

```json
{
  "mcpServers": {
    "apify-shopify-products-price-drift": {
      "url": "https://mcp.apify.com?tools=aurelia-labs/shopify-products-price-drift-mcp"
    }
  }
}
```

---

## ⚡ Ready-to-Import n8n Automation Template

Automate competitor price and stock monitoring in 60 seconds with [`n8n_workflows/shopify_competitor_price_alert.json`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/n8n_workflows/shopify_competitor_price_alert.json):

1. Open [Shopify Products, Prices & Inventory Scraper + Drift Monitor on Apify Store](https://apify.com/aurelia-labs/shopify-products-price-drift-mcp) and grab your API token (**Apify includes `$5/mo` in free platform credits** — enough for hundreds of scheduled drift checks at `$0.005`/store comparison + `$0.0008`/drifted product).
2. In **n8n**, click **Workflows -> Import from File** and upload [`shopify_competitor_price_alert.json`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/n8n_workflows/shopify_competitor_price_alert.json).
3. Set `APIFY_API_TOKEN` and `SLACK_WEBHOOK_URL` (or enable the optional Telegram node with `TELEGRAM_BOT_TOKEN` & `TELEGRAM_CHAT_ID`), seed your store baseline once with `baselineOnly: true`, and receive instant Slack/Telegram alerts whenever competitor prices, compare-at discounts, or stock availability change.
