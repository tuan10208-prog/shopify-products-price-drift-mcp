<p align="center">
  <img src="https://raw.githubusercontent.com/tuan10208-prog/shopify-products-price-drift-mcp/main/assets/icon.png" alt="Shopify Products, Prices & Inventory Scraper + Drift Monitor icon" width="96" height="96" />
</p>

# Shopify Products, Prices & Inventory Scraper + Drift Monitor (`aurelia-labs/shopify-products-price-drift-mcp`)

Extract **normalized Shopify products, Decimal-accurate prices, compare-at prices, and boolean stock availability** via pure HTTP (`<= 256MB` container RAM, zero browser overhead), and track **price/availability drift in batch mode (`onlyChanges`)** with crash-safe named KV snapshots — available both as a **100% free MIT local CLI / stdio MCP server** and an optional **Apify Pay-Per-Event & Multi-Tenant Standby `/mcp`** Actor.

---

## Honest Scope, Availability & Storefront Tiers

- **Boolean Availability Only (Never Inventory Quantities):** Every variant reports `available: bool` read strictly from `.get("available")` (or schema.org `InStock` / `OutOfStock` in JSON-LD). It **only reports availability (`available: true/false`), never inventory counts (`inventory_quantity` is never extracted or emitted)**.
- **No Unverified Coverage Claims:** Store catalog accessibility depends on each merchant's configuration, `robots.txt`, WAF rules, and opt-out status; no percentage of open stores is claimed or guaranteed.
- **3-Tier Pure-HTTP Engine:**
  - **Tier-1 (`/products.json?limit=250&page=K`):** Streams page-by-page, drops `body_html` by default, deletes parsed page buffers immediately (`RAM <= 96MB`), deduplicates by `product.id`, and sorts variants by `variant.id`. Never rehosts images.
  - **Tier-2 (`/sitemap_products_1.xml` -> `/products/{handle}.js` or JSON-LD):** Activated **only when Tier-1 returns HTTP 404**. Default `maxProducts` is `300` (hard-capped at `1,000`, `600s` run timeout), setting `truncated: true` when the cap or deadline is hit. Guards XML with a strict `<!DOCTYPE`/`<!ENTITY` XXE check and `35 MB` decompression cap.
  - **Tier-3 (Fail-Fast Zero-Charge Halt):** Halts in `< 2s` with **zero result events charged** and records diagnostics in `RUN_DIAGNOSTICS.json` on HTTP `403`/WAF, `robots.txt` Disallow (custom RFC 9309 matcher supporting `*` and `$`), domains in [`data/merchant_optout_domains.txt`](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/data/merchant_optout_domains.txt), Hydrogen storefronts without a public catalog, or HTTP `429` after 2 retries.
- **Polite & SSRF-Pinned Networking:** Honest User-Agent (`AureliaShopifyMonitor/1.0 (+https://github.com/tuan10208-prog/shopify-products-price-drift-mcp)`), strict `<= 1 req/s/host` rate limiter respecting `Retry-After` (`MAX_429_RETRIES=2`), max 3 redirects restricted to the same registrable domain or `*.myshopify.com` with fresh public-IP DNS pinning per hop, blocking private/link-local/`169.254.169.254`/IPv4-mapped IPv6 addresses and non-HTTPS schemes (`file:`, `gopher:`).

---

## Batch Drift Monitor (`onlyChanges=true`) vs. Stateless Standby MCP

- **Batch Drift Mode (`onlyChanges=true`, batch only):**
  - Stores compact `variant_id -> (price, compare_at_price, available)` snapshots sharded at **5,000 variants per record** inside the user's named Key-Value Store (`shopify-drift-snapshots`).
  - Prices are normalized with `Decimal` (`compare_at_price: null` normalizes identically to `""`), and variants are flagged `removed` **only after 2 consecutive untruncated scans missing**.
  - **Crash-Safe Commit Protocol:** Writes `pending_next` before billing, charges `store_snapshot_compared` + per-product `product_drift_detected` (with `variant_changes[]`), pushes delivered drift records, and promotes `baseline = old_baseline + only delivered changes`. If `pending_next` is found at startup, it promotes cleanly, returns `recovered_uncertain: true`, and charges nothing for that recovery run.
  - If no baseline exists yet, returns `no_baseline` and charges **zero result events**.
- **Stateless Multi-Tenant Standby MCP (`/mcp`):**
  - Exposes **only** `get_shopify_products` (`maxProducts` default `100`, capped at `250` per call).
  - Strictly stateless (never touches KV storage and rejects `onlyChanges`, `monitorKey`, `baselineOnly`, `snapshotStoreName`).
  - Charges `product_extracted` per `X-Actor-Request-ID` before delivering results.

---

## Pay-Per-Event (PPE) Pricing — Optional Cloud Hosting

> **Free MIT Local Edition vs. Optional Cloud:** Local **stdio MCP** (`python -m src.mcp_server`) and **local CLI** (`python -m src.main`) are **100% free and open-source under the [MIT License](https://github.com/tuan10208-prog/shopify-products-price-drift-mcp/blob/main/LICENSE)** (zero credits). Hosted **Apify Store** execution ([`apify.com/aurelia-labs/shopify-products-price-drift-mcp`](https://apify.com/aurelia-labs/shopify-products-price-drift-mcp)) bills per event (verified against Actor `pricingInfos`; no `apify-default-dataset-item`):

| Event | Price (USD) | Role | When Billed |
|---|---:|---|---|
| `apify-actor-start` | `$0.00005` | Platform startup (batch) | Managed automatically by Apify on batch run start (never manually charged in code). |
| `product_extracted` | `$0.0008` | **Primary Event** | Per normalized product delivered in full batch mode (`onlyChanges=false`) or Standby `get_shopify_products`. |
| `store_snapshot_compared` | `$0.005` | Secondary Event (batch drift) | Per store compared against a valid baseline when `onlyChanges=true` (including 0-change comparisons). |
| `product_drift_detected` | `$0.0008` | Secondary Event (batch drift) | Per product-level drift event (containing `variant_changes[]`) when `onlyChanges=true`. |

> **Billing Transparency:** `no_baseline` and Tier-3 halts charge **zero result events** (`product_extracted`, `store_snapshot_compared`, `product_drift_detected`); platform startup fees (`apify-actor-start`) may still apply on batch runs (`no_baseline/Tier-3 không tính result event nào; phí khởi động nền tảng có thể áp dụng ở batch`).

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
