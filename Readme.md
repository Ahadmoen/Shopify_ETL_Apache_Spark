# Shopify → BigQuery ETL Pipeline

A daily ETL pipeline that extracts Shopify order and product data and loads it into Google BigQuery. Mirrors the structure of the Facebook Ads pipeline.

---

## Table of Contents

1. [Getting Your Shopify Access Token](#1-getting-your-shopify-access-token)
2. [Pipeline Configuration](#2-pipeline-configuration)
3. [How the Pipeline Works](#3-how-the-pipeline-works)
4. [BigQuery Schema](#4-bigquery-schema)
5. [Running the Pipeline](#5-running-the-pipeline)
6. [Scheduling (Daily Automation)](#6-scheduling-daily-automation)

---

## 1. Getting Your Shopify Access Token

Shopify Partner apps require a 3-step OAuth flow to generate a permanent `shpat_` access token. Here's exactly how to do it.

### Prerequisites
- A Shopify Partner account at [partners.shopify.com](https://partners.shopify.com)
- Your app created in the Partner Dashboard with the required scopes
- Your store's `.myshopify.com` URL

### Step 1 — Create an App in Partner Dashboard

1. Go to [partners.shopify.com](https://partners.shopify.com) → **Apps** → **Create app**
2. Name it (e.g. `ETL Pipeline`) and click **Create app**
3. Go to **Versions** → select your version → **Configuration**
4. Under **Access → Scopes**, add:
   ```
   read_all_orders, read_inventory, read_orders, read_products
   ```
5. Set **App URL** and **Redirect URLs** to `http://localhost`
6. Click **Save**
7. Go to **Settings** → copy your **Client ID** and **Client Secret**

### Step 2 — Install the App on Your Store (Get Authorization Code)

Paste this URL in your browser (replace values with yours):

```
https://{YOUR_STORE}.myshopify.com/admin/oauth/authorize?client_id={CLIENT_ID}&redirect_uri=http://localhost&scope=read_all_orders,read_orders,read_products,read_inventory
```

**Example:**
```
https://gm8qi0-1j.myshopify.com/admin/oauth/authorize?client_id=7629fbf79346a9b086794de92863dde1&redirect_uri=http://localhost&scope=read_all_orders,read_orders,read_products,read_inventory
```

After clicking **Install**, your browser redirects to a broken localhost page. That's expected. Copy the `code=` value from the URL:

```
http://localhost/?code=26f6fa4002729e27d57&hmac=...&shop=gm8qi0-1j.myshopify.com
                  ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                  Copy this code
```

### Step 3 — Exchange Code for Permanent Access Token

Run this in your terminal (replace `PASTE_CODE_HERE` with the code from Step 2):

```bash
curl -X POST https://gm8qi0-1j.myshopify.com/admin/oauth/access_token \
  -H "Content-Type: application/json" \
  -d '{
    "client_id": "7629fbf79346a9b086794de92863dde1",
    "client_secret": "shpss_dac2e141100cc9e664bad",
    "code": "PASTE_CODE_HERE"
  }'
```

**Response:**
```json
{
  "access_token": "shpat_abdd8887ca3f",
  "scope": "read_inventory,read_orders,read_products"
}
```

✅ The `shpat_` token is your permanent access token. Copy it into the pipeline config.

> ⚠️ **Important:** Each authorization `code` can only be used once and expires in 10 minutes. If it fails, repeat Step 2 to get a new code.

---

## 2. Pipeline Configuration

Open `shopify_etl.py` and update the following sections:

### Shopify Stores

```python
SHOPIFY_STORES = [
    {
        "shop_url":     "your-store.myshopify.com",   # from your browser URL
        "access_token": "shpat_xxxxxxxxxxxxxxxx",      # from Step 3 above
        "account_name": "Your Store Name",             # display name (your choice)
    },
    # Add more stores here for multi-store support
]
```

### BigQuery Config

```python
BQ_PROJECT = "your-gcp-project-id"
BQ_DATASET = "your_dataset"
BQ_TABLE   = "Shopify_Orders"
```

### Google Cloud Service Account

Replace `SERVICE_ACCOUNT_INFO` with your own service account JSON credentials. The service account needs the **BigQuery Data Editor** and **BigQuery Job User** roles.

---

## 3. How the Pipeline Works

```
Shopify REST API
      │
      ▼
┌─────────────────────┐
│  build_product_cache │  ← Fetches all products via direct requests.get()
│  (requests library)  │    Builds a dict keyed by product_id
└─────────────────────┘
      │
      ▼
┌─────────────────────┐
│   fetch_orders       │  ← Paginates through all orders in date range
│   (ShopifyAPI lib)   │    250 orders per page, with rate-limit pauses
└─────────────────────┘
      │
      ▼
┌─────────────────────┐
│   order_to_rows      │  ← Expands each order into one row per line item
│                      │    Joins product cache for product-level fields
│                      │    On-demand fetch for deleted/missing products
└─────────────────────┘
      │
      ▼
┌─────────────────────┐
│   save_parquet       │  ← Writes to local .parquet file (zstd compressed)
│   (PyArrow)          │    All BIGNUMERIC fields use decimal128(38,9)
│                      │    DATE field uses pa.date32() for BQ compatibility
└─────────────────────┘
      │
      ▼
┌─────────────────────┐
│  BigQuery Upload     │  ← Loads parquet file via load_table_from_file()
│  WRITE_APPEND        │    Auto-creates table on first run
└─────────────────────┘
```

### Key Design Decisions

| Decision | Reason |
|---|---|
| One row per line item | Matches Windsor/Shopify schema spec |
| Product cache built upfront | Avoids N+1 API calls per order |
| `requests` for product cache | ShopifyAPI library `Product.find()` returns 0 results (library bug) |
| On-demand product fetch | Handles products deleted from Shopify after order was placed |
| `pa.date32()` for DATE field | BigQuery DATE requires int32 encoding, not string |
| `WRITE_APPEND` | Same pattern as Facebook Ads pipeline; auto-creates table |

### Multi-Store Support

Add multiple entries to `SHOPIFY_STORES`. The pipeline runs them in parallel using `ThreadPoolExecutor` with `MAX_WORKERS = 2`.

---

## 4. BigQuery Schema

| Field | Type | Description |
|---|---|---|
| `account_id` | STRING | Store's myshopify.com URL |
| `account_name` | STRING | Friendly store name |
| `datasource` | STRING | Always `"Shopify"` |
| `date` | DATE | Order creation date (YYYY-MM-DD) |
| `line_item__name` | STRING | Product variant name |
| `line_item__price` | BIGNUMERIC | Line item price before discounts |
| `line_item__product_id` | STRING | Shopify product ID |
| `line_item__quantity` | BIGNUMERIC | Units purchased |
| `line_item__refunds_price` | BIGNUMERIC | Refunded amount for this line item |
| `line_item__sku` | STRING | Stock keeping unit |
| `line_item__title` | STRING | Product title |
| `line_item__unfulfilled_quantity` | BIGNUMERIC | Units not yet fulfilled |
| `line_item__variant_unit_cost` | BIGNUMERIC | Unit cost (requires cost permission) |
| `line_item__vendor` | STRING | Supplier name |
| `order_cost_of_goods_sold` | BIGNUMERIC | Sum of qty × unit cost |
| `order_created_at` | STRING | Full ISO 8601 order timestamp |
| `order_current_subtotal_price` | BIGNUMERIC | Subtotal after edits/returns |
| `order_financial_status` | STRING | `paid`, `pending`, `refunded`, etc. |
| `order_fulfillment_status` | STRING | `fulfilled`, `partial`, `unfulfilled` |
| `order_gross_sales` | BIGNUMERIC | qty × price for this line item |
| `order_id` | STRING | Unique Shopify order ID |
| `order_net_payment` | BIGNUMERIC | Total received minus refunds |
| `order_net_sales` | BIGNUMERIC | Gross - discounts - refunds |
| `order_product_price` | BIGNUMERIC | Line item price |
| `order_refunds` | STRING | Comma-separated refund IDs |
| `order_refunds_subtotal` | BIGNUMERIC | Total refunded across all refunds |
| `order_return_status` | STRING | Order return status |
| `order_shipping_price` | BIGNUMERIC | Pre-tax shipping (no discounts) |
| `order_total_discounts` | BIGNUMERIC | Total discounts applied |
| `order_total_price` | BIGNUMERIC | Current total including tax |
| `product_id` | STRING | Shopify product ID |
| `product_inventory_quantity` | BIGNUMERIC | Total stock across all variants |
| `product_price` | BIGNUMERIC | First variant price |
| `product_status` | STRING | `active`, `archived`, `draft` |
| `product_tags` | STRING | Comma-separated tags |
| `product_title` | STRING | Product title |
| `product_type` | STRING | Product type/category |
| `product_variant_inventory_item_cost` | BIGNUMERIC | Variant unit cost |
| `product_variant_price` | BIGNUMERIC | Variant price |
| `product_variant_sku` | STRING | Variant SKU |
| `product_vendor` | STRING | Product vendor/supplier |
| `source` | STRING | Always `"Shopify"` |

---

## 5. Running the Pipeline

### Install Dependencies

```bash
pip install ShopifyAPI pyarrow google-cloud-bigquery aiohttp
```

### Run for Yesterday (Default)

```python
python shopify_etl.py
```

### Backfill a Date Range

Edit `main()` at the bottom of the file:

```python
def main():
    START = "2026-01-01"   # backfill start date
    END   = "2026-04-28"   # backfill end date
    ...
```

### Avoid Duplicates After Accidental Double-Run

Run this in BigQuery console:

```sql
CREATE OR REPLACE TABLE `your-project.your_dataset.Shopify_Orders` AS
SELECT DISTINCT * FROM `your-project.your_dataset.Shopify_Orders`;
```

---

## 6. Scheduling (Daily Automation)

### Option A — Cron Job (Linux/Mac)

```bash
# Edit crontab
crontab -e

# Add this line to run daily at 6am UTC
0 6 * * * /usr/bin/python3 /path/to/shopify_etl.py >> /var/log/shopify_etl.log 2>&1
```

### Option B — Google Cloud Scheduler + Cloud Run

1. Containerize the script with Docker
2. Push to Google Container Registry
3. Deploy to Cloud Run
4. Create a Cloud Scheduler job targeting the Cloud Run URL

### Option C — GitHub Actions

```yaml
# .github/workflows/shopify_etl.yml
name: Shopify ETL

on:
  schedule:
    - cron: '0 6 * * *'   # daily at 6am UTC
  workflow_dispatch:        # allow manual trigger

jobs:
  run-etl:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-python@v4
        with:
          python-version: '3.12'
      - run: pip install ShopifyAPI pyarrow google-cloud-bigquery aiohttp
      - run: python shopify_etl.py
        env:
          # Store secrets in GitHub → Settings → Secrets
          SHOPIFY_ACCESS_TOKEN: ${{ secrets.SHOPIFY_ACCESS_TOKEN }}
```

---

## File Structure

```
├── shopify_etl.py          # Main ETL pipeline
├── README.md               # This file
├── data/
│   └── raw/                # Temporary parquet files (auto-created)
└── shopify_extraction.log  # Log file (auto-created)
```

---

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `ModuleNotFoundError: shopify` | Wrong package name | Use `pip install ShopifyAPI` not `shopify` |
| `Date type (7) is not int32` | DATE field written as string | Use `pa.date32()` in schema + `datetime.date` objects |
| `ParquetOptions unexpected keyword` | Old BQ client API | Remove `parquet_options` from `LoadJobConfig` |
| Product columns empty | ShopifyAPI `Product.find()` bug | Pipeline uses `requests.get()` directly instead |
| `404 Not found: Table` | Table doesn't exist yet | `WRITE_APPEND` auto-creates it on first run |
| OAuth `invalid_request` | Wrong redirect_uri | Must match exactly what's set in Partner Dashboard app settings |
| Auth code expired | Code is single-use, 10min TTL | Repeat Step 2 of OAuth flow to get a fresh code |
