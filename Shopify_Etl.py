!pip install ShopifyAPI pyarrow google-cloud-bigquery aiohttp -q

import os
import time
import asyncio
import aiohttp
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timedelta, date, timezone
from typing import List, Dict, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
import shopify  # from ShopifyAPI package

from google.cloud import bigquery
from google.oauth2 import service_account

# =============================================
# CONFIG
# =============================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("shopify_extraction.log")],
)
logger = logging.getLogger(__name__)

# ── Shopify stores ────────────────────────────────────────────────────────────
SHOPIFY_STORES = [
    {
        "shop_url":     "gm8qi0-1j.myshopify.com",
        "access_token": "shpat_abdd8c7ca3f",
        "account_name": "Filigree Home Decor",
    },
]

RAW_DIR = "./data/raw/"
os.makedirs(RAW_DIR, exist_ok=True)

BQ_PROJECT = "venom-scent-476112"
BQ_DATASET = "venom"
BQ_TABLE   = "Shopify_Orders"

MAX_WORKERS = 2
PAGE_SIZE   = 250

# =============================================
# INLINE SERVICE ACCOUNT CREDENTIALS
# =============================================
SERVICE_ACCOUNT_INFO = {
    "type": "servicnt",
    "project_id": "venom76112",
    "private_key_id": "747233595b887",
    "private_key": (
        "-----BEGIN PRIVATE KEY-----\n"
        "MIIEvwIBADANBgkqhkiG9w0BAQEFAASCBKkwggSlAgEAAoIBAQCpt7JP542yLxl9\n"
        "bG89gz17I4Oe1tXq9jqq13cdUvMy0mYketThS+f+htYSMM4qzqOY+fx/L2uzVT1Q\n"
        "Utyz9u0MsRsT8xkkaB9Nqr7OkGa7IpT4P5MF5YmwWPaiC5Q5\n"
        "CehBO7AKOwKBgQCaHPbsF+CHN3q6vLZyIxkAOuudjTg0+dyG7g5Ktt5K2Wnb+1+M\n"
        "uJ2n7Of4KhfICls3BcGxr4I1NPavK45IONPyJXZvPEI1saxeJWrI/uGQi6kV4Cyz\n"
        "kuOKsNMtdT66qICUzJDLWmAonHLHLJ0jc+8sq8KFEfcyDQxGTAuZK7iskQKBgQCL\n"
        "OlBe2VEzjNMF2vsdVjP2b8hVzDLQOXeIP9y6HIPuBAUMTZep0dqa\n"
        "YsApmiv5JzUdQJa4ZFqb2MnoXjKXZroOPuVhuhUWZru/tDCVjxrHw7YtQuqm5o64\n"
        "Ru9G9kWsSdIsUCHe3+Q8/xMhYQ==\n"
        "-----END PRIVATE KEY-----\n"
    ),
    "client_email": "etl-12rviceaccount.com",
    "client_id": "101840655432714022834",
    "auth_uri": "https://ac.com/o/oauth2/auth",
    "token_uri": "https://oaus.com/token",
    "auth_provider_x509_cert_url": "https://www.googluth2/v1/certs",
    "client_x509_cert_url": "https://www.googleent-476112.iam.gserviceaccount.com",
    "universe_domain": "googleapis.com",
}

# =============================================
# HELPERS
# =============================================
def safe_decimal(x, default=None) -> Optional[float]:
    if x is None or x == "":
        return default
    try:
        return float(x)
    except (ValueError, TypeError):
        return default

def safe_str(x) -> Optional[str]:
    if x is None:
        return None
    return str(x).strip() or None

def safe_date_str(s) -> Optional[str]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).strftime("%Y-%m-%d")
    except Exception:
        return str(s)[:10] if len(str(s)) >= 10 else None

# =============================================
# PRODUCT CACHE  (uses requests directly — avoids ShopifyAPI library bug)
# =============================================
def build_product_cache(store_url: str, access_token: str) -> Dict[str, Dict]:
    import requests as _requests

    cache: Dict[str, Dict] = {}
    since_id = 0
    headers  = {"X-Shopify-Access-Token": access_token}
    base_url = f"https://{store_url}/admin/api/2024-01/products.json"

    while True:
        params = {"limit": PAGE_SIZE, "since_id": since_id, "status": "any"}
        resp   = _requests.get(base_url, headers=headers, params=params)
        if resp.status_code != 200:
            logger.error(f"Product fetch failed: {resp.status_code} {resp.text}")
            break
        products = resp.json().get("products", [])
        if not products:
            break

        for p in products:
            pid       = str(p["id"])
            total_inv = 0
            variants_data = []
            for v in (p.get("variants") or []):
                qty = v.get("inventory_quantity") or 0
                total_inv += int(qty)
                variants_data.append({
                    "variant_id": str(v["id"]),
                    "price":      safe_decimal(v.get("price")),
                    "sku":        safe_str(v.get("sku")),
                    "cost":       None,  # requires separate inventory_items call
                })
            first_price = safe_decimal(p["variants"][0]["price"]) if p.get("variants") else None
            cache[pid] = {
                "product_id":                 pid,
                "product_title":              safe_str(p.get("title")),
                "product_type":               safe_str(p.get("product_type")),
                "product_vendor":             safe_str(p.get("vendor")),
                "product_tags":               safe_str(p.get("tags")),
                "product_status":             safe_str(p.get("status")),
                "product_inventory_quantity": float(total_inv),
                "product_price":              first_price,
                "variants":                   variants_data,
            }

        if len(products) < PAGE_SIZE:
            break
        since_id = products[-1]["id"]
        time.sleep(0.3)

    logger.info(f"Product cache built: {len(cache)} products")
    return cache


def get_variant_info(product_cache: Dict, product_id: str, variant_id: str) -> Dict:
    pid = str(product_id) if product_id else ""
    vid = str(variant_id) if variant_id else ""
    prod = product_cache.get(pid, {})
    for v in prod.get("variants", []):
        if v["variant_id"] == vid:
            return v
    variants = prod.get("variants", [])
    return variants[0] if variants else {}


def fetch_product_on_demand(product_id: str, access_token: str, store_url: str, product_cache: Dict) -> Dict:
    """Fetch a single product by ID and add it to the cache (for deleted/missing products)."""
    import requests as _requests
    pid = str(product_id)
    if pid in product_cache:
        return product_cache[pid]
    try:
        url  = f"https://{store_url}/admin/api/2024-01/products/{pid}.json"
        resp = _requests.get(url, headers={"X-Shopify-Access-Token": access_token})
        if resp.status_code != 200:
            return {}
        p = resp.json().get("product", {})
        if not p:
            return {}
        total_inv = 0
        variants_data = []
        for v in (p.get("variants") or []):
            qty = v.get("inventory_quantity") or 0
            total_inv += int(qty)
            variants_data.append({
                "variant_id": str(v["id"]),
                "price":      safe_decimal(v.get("price")),
                "sku":        safe_str(v.get("sku")),
                "cost":       None,
            })
        entry = {
            "product_id":                 pid,
            "product_title":              safe_str(p.get("title")),
            "product_type":               safe_str(p.get("product_type")),
            "product_vendor":             safe_str(p.get("vendor")),
            "product_tags":               safe_str(p.get("tags")),
            "product_status":             safe_str(p.get("status")),
            "product_inventory_quantity": float(total_inv),
            "product_price":              safe_decimal(p["variants"][0]["price"]) if p.get("variants") else None,
            "variants":                   variants_data,
        }
        product_cache[pid] = entry
        return entry
    except Exception as e:
        logger.warning(f"On-demand product fetch failed for {pid}: {e}")
        return {}

# =============================================
# ORDER → ROW (one row per line item)
# =============================================
def compute_refund_total(order) -> float:
    total = 0.0
    for ref in (getattr(order, "refunds", None) or []):
        for rli in (getattr(ref, "refund_line_items", None) or []):
            total += safe_decimal(getattr(rli, "subtotal", 0), 0.0)
    return total

def get_refund_ids(order) -> Optional[str]:
    ids = [str(r.id) for r in (getattr(order, "refunds", None) or [])]
    return ",".join(ids) if ids else None

def get_line_item_refund(order, line_item_id: int) -> float:
    total = 0.0
    for ref in (getattr(order, "refunds", None) or []):
        for rli in (getattr(ref, "refund_line_items", None) or []):
            if getattr(rli, "line_item_id", None) == line_item_id:
                total += safe_decimal(getattr(rli, "subtotal", 0), 0.0)
    return total

def order_to_rows(order, store_url, account_name, product_cache, report_date, access_token="") -> List[Dict]:
    rows = []

    order_id           = safe_str(order.id)
    created_at_str     = safe_str(getattr(order, "created_at", None))
    order_date         = safe_date_str(created_at_str)
    subtotal_price     = safe_decimal(getattr(order, "subtotal_price", None))
    total_price        = safe_decimal(getattr(order, "total_price", None))
    total_discounts    = safe_decimal(getattr(order, "total_discounts", None))
    shipping_lines     = getattr(order, "shipping_lines", None) or []
    shipping_price     = sum(safe_decimal(getattr(sl, "price", 0), 0.0) for sl in shipping_lines)
    refunds_subtotal   = compute_refund_total(order)
    net_payment        = round((safe_decimal(getattr(order, "total_price", 0), 0.0)) - refunds_subtotal, 4)
    net_sales          = round((subtotal_price or 0.0) - (total_discounts or 0.0) - refunds_subtotal, 4)
    financial_status   = safe_str(getattr(order, "financial_status", None))
    fulfillment_status = safe_str(getattr(order, "fulfillment_status", None))
    return_status      = safe_str(getattr(order, "return_status", None))
    refund_ids         = get_refund_ids(order)
    order_cogs         = 0.0
    line_items         = getattr(order, "line_items", None) or []

    for li in line_items:
        li_id           = getattr(li, "id", None)
        product_id      = safe_str(getattr(li, "product_id", None))
        variant_id      = safe_str(getattr(li, "variant_id", None))
        quantity        = safe_decimal(getattr(li, "quantity", None))
        li_price        = safe_decimal(getattr(li, "price", None))
        # Try cache first; fall back to on-demand API fetch for deleted/missing products
        if product_id and str(product_id) not in product_cache:
            fetch_product_on_demand(product_id, access_token, store_url, product_cache)
        variant_info    = get_variant_info(product_cache, product_id, variant_id)
        variant_cost    = variant_info.get("cost")
        if variant_cost is not None and quantity is not None:
            order_cogs += variant_cost * quantity
        li_refund       = get_line_item_refund(order, li_id)
        gross_sales_li  = round((li_price or 0.0) * (quantity or 0.0), 4)
        unfulfilled_qty = safe_decimal(getattr(li, "fulfillable_quantity", None))
        prod_info       = product_cache.get(product_id or "", {})

        rows.append({
            "account_id":                          store_url,
            "account_name":                        account_name,
            "datasource":                          "Shopify",
            "source":                              "Shopify",
            "date":                                order_date,
            "line_item__name":                     safe_str(getattr(li, "name", None)),
            "line_item__price":                    li_price,
            "line_item__product_id":               product_id,
            "line_item__quantity":                 quantity,
            "line_item__refunds_price":            li_refund if li_refund else None,
            "line_item__sku":                      safe_str(getattr(li, "sku", None)),
            "line_item__title":                    safe_str(getattr(li, "title", None)),
            "line_item__unfulfilled_quantity":     unfulfilled_qty,
            "line_item__variant_unit_cost":        variant_cost,
            "line_item__vendor":                   safe_str(getattr(li, "vendor", None)),
            "order_cost_of_goods_sold":            round(order_cogs, 4) if order_cogs else None,
            "order_created_at":                    created_at_str,
            "order_current_subtotal_price":        subtotal_price,
            "order_financial_status":              financial_status,
            "order_fulfillment_status":            fulfillment_status,
            "order_gross_sales":                   gross_sales_li,
            "order_id":                            order_id,
            "order_net_payment":                   net_payment,
            "order_net_sales":                     net_sales,
            "order_product_price":                 li_price,
            "order_refunds":                       refund_ids,
            "order_refunds_subtotal":              refunds_subtotal if refunds_subtotal else None,
            "order_return_status":                 return_status,
            "order_shipping_price":                shipping_price if shipping_price else None,
            "order_total_discounts":               total_discounts,
            "order_total_price":                   total_price,
            "product_id":                          prod_info.get("product_id"),
            "product_inventory_quantity":          prod_info.get("product_inventory_quantity"),
            "product_price":                       prod_info.get("product_price"),
            "product_status":                      prod_info.get("product_status"),
            "product_tags":                        prod_info.get("product_tags"),
            "product_title":                       prod_info.get("product_title"),
            "product_type":                        prod_info.get("product_type"),
            "product_variant_inventory_item_cost": variant_cost,
            "product_variant_price":               variant_info.get("price"),
            "product_variant_sku":                 variant_info.get("sku"),
            "product_vendor":                      prod_info.get("product_vendor"),
        })

    return rows

# =============================================
# FETCH ORDERS
# =============================================
def fetch_orders(store_url, access_token, account_name, start, end, product_cache) -> List[Dict]:
    session = shopify.Session(store_url, "2024-01", access_token)
    shopify.ShopifyResource.activate_session(session)

    end_dt   = (datetime.strptime(end, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
    all_rows: List[Dict] = []
    since_id = 0

    logger.info(f"[{store_url}] Fetching orders {start} → {end}")
    while True:
        try:
            orders = shopify.Order.find(
                limit=PAGE_SIZE,
                since_id=since_id,
                created_at_min=f"{start}T00:00:00",
                created_at_max=f"{end_dt}T00:00:00",
                status="any",
            )
        except Exception as e:
            logger.error(f"[{store_url}] Order fetch error: {e}")
            break

        if not orders:
            break

        for order in orders:
            try:
                rows = order_to_rows(order, store_url, account_name, product_cache, start, access_token)
                all_rows.extend(rows)
            except Exception as e:
                logger.error(f"[{store_url}] Order {getattr(order,'id','?')} error: {e}")

        if len(orders) < PAGE_SIZE:
            break
        since_id = orders[-1].id
        time.sleep(0.3)

    shopify.ShopifyResource.clear_session()
    logger.info(f"[{store_url}] Total rows: {len(all_rows)}")
    return all_rows

# =============================================
# PARQUET SCHEMA & SAVE
# =============================================
BN = pa.decimal128(38, 9)

SCHEMA = pa.schema([
    pa.field("account_id",                          pa.string()),
    pa.field("account_name",                        pa.string()),
    pa.field("datasource",                          pa.string()),
    pa.field("date",                                pa.date32()),
    pa.field("line_item__name",                     pa.string()),
    pa.field("line_item__price",                    BN),
    pa.field("line_item__product_id",               pa.string()),
    pa.field("line_item__quantity",                 BN),
    pa.field("line_item__refunds_price",            BN),
    pa.field("line_item__sku",                      pa.string()),
    pa.field("line_item__title",                    pa.string()),
    pa.field("line_item__unfulfilled_quantity",     BN),
    pa.field("line_item__variant_unit_cost",        BN),
    pa.field("line_item__vendor",                   pa.string()),
    pa.field("order_cost_of_goods_sold",            BN),
    pa.field("order_created_at",                    pa.string()),
    pa.field("order_current_subtotal_price",        BN),
    pa.field("order_financial_status",              pa.string()),
    pa.field("order_fulfillment_status",            pa.string()),
    pa.field("order_gross_sales",                   BN),
    pa.field("order_id",                            pa.string()),
    pa.field("order_net_payment",                   BN),
    pa.field("order_net_sales",                     BN),
    pa.field("order_product_price",                 BN),
    pa.field("order_refunds",                       pa.string()),
    pa.field("order_refunds_subtotal",              BN),
    pa.field("order_return_status",                 pa.string()),
    pa.field("order_shipping_price",                BN),
    pa.field("order_total_discounts",               BN),
    pa.field("order_total_price",                   BN),
    pa.field("product_id",                          pa.string()),
    pa.field("product_inventory_quantity",          BN),
    pa.field("product_price",                       BN),
    pa.field("product_status",                      pa.string()),
    pa.field("product_tags",                        pa.string()),
    pa.field("product_title",                       pa.string()),
    pa.field("product_type",                        pa.string()),
    pa.field("product_variant_inventory_item_cost", BN),
    pa.field("product_variant_price",               BN),
    pa.field("product_variant_sku",                 pa.string()),
    pa.field("product_vendor",                      pa.string()),
    pa.field("source",                              pa.string()),
])

def save_parquet(rows: List[Dict], path: str, store_url: str):
    import decimal

    def dec(rows, key):
        return [decimal.Decimal(str(v)) if v is not None else None for v in [r.get(key) for r in rows]]

    def txt(rows, key):
        return [r.get(key) for r in rows]

    def dat(rows, key):
        result = []
        for r in rows:
            v = r.get(key)
            if v is None:
                result.append(None)
            else:
                try:
                    result.append(datetime.strptime(str(v)[:10], "%Y-%m-%d").date())
                except Exception:
                    result.append(None)
        return result

    table = pa.table(
        {
            "account_id":                          txt(rows, "account_id"),
            "account_name":                        txt(rows, "account_name"),
            "datasource":                          txt(rows, "datasource"),
            "date":                                dat(rows, "date"),
            "line_item__name":                     txt(rows, "line_item__name"),
            "line_item__price":                    dec(rows, "line_item__price"),
            "line_item__product_id":               txt(rows, "line_item__product_id"),
            "line_item__quantity":                 dec(rows, "line_item__quantity"),
            "line_item__refunds_price":            dec(rows, "line_item__refunds_price"),
            "line_item__sku":                      txt(rows, "line_item__sku"),
            "line_item__title":                    txt(rows, "line_item__title"),
            "line_item__unfulfilled_quantity":     dec(rows, "line_item__unfulfilled_quantity"),
            "line_item__variant_unit_cost":        dec(rows, "line_item__variant_unit_cost"),
            "line_item__vendor":                   txt(rows, "line_item__vendor"),
            "order_cost_of_goods_sold":            dec(rows, "order_cost_of_goods_sold"),
            "order_created_at":                    txt(rows, "order_created_at"),
            "order_current_subtotal_price":        dec(rows, "order_current_subtotal_price"),
            "order_financial_status":              txt(rows, "order_financial_status"),
            "order_fulfillment_status":            txt(rows, "order_fulfillment_status"),
            "order_gross_sales":                   dec(rows, "order_gross_sales"),
            "order_id":                            txt(rows, "order_id"),
            "order_net_payment":                   dec(rows, "order_net_payment"),
            "order_net_sales":                     dec(rows, "order_net_sales"),
            "order_product_price":                 dec(rows, "order_product_price"),
            "order_refunds":                       txt(rows, "order_refunds"),
            "order_refunds_subtotal":              dec(rows, "order_refunds_subtotal"),
            "order_return_status":                 txt(rows, "order_return_status"),
            "order_shipping_price":                dec(rows, "order_shipping_price"),
            "order_total_discounts":               dec(rows, "order_total_discounts"),
            "order_total_price":                   dec(rows, "order_total_price"),
            "product_id":                          txt(rows, "product_id"),
            "product_inventory_quantity":          dec(rows, "product_inventory_quantity"),
            "product_price":                       dec(rows, "product_price"),
            "product_status":                      txt(rows, "product_status"),
            "product_tags":                        txt(rows, "product_tags"),
            "product_title":                       txt(rows, "product_title"),
            "product_type":                        txt(rows, "product_type"),
            "product_variant_inventory_item_cost": dec(rows, "product_variant_inventory_item_cost"),
            "product_variant_price":               dec(rows, "product_variant_price"),
            "product_variant_sku":                 txt(rows, "product_variant_sku"),
            "product_vendor":                      txt(rows, "product_vendor"),
            "source":                              txt(rows, "source"),
        },
        schema=SCHEMA,
    )
    pq.write_table(table, path, compression="zstd")
    logger.info(f"[{store_url}] Saved → {path}")

# =============================================
# BQ SCHEMA
# =============================================
BQ_SCHEMA = [
    bigquery.SchemaField("account_id",                          "STRING"),
    bigquery.SchemaField("account_name",                        "STRING"),
    bigquery.SchemaField("datasource",                          "STRING"),
    bigquery.SchemaField("date",                                "DATE"),
    bigquery.SchemaField("line_item__name",                     "STRING"),
    bigquery.SchemaField("line_item__price",                    "BIGNUMERIC"),
    bigquery.SchemaField("line_item__product_id",               "STRING"),
    bigquery.SchemaField("line_item__quantity",                 "BIGNUMERIC"),
    bigquery.SchemaField("line_item__refunds_price",            "BIGNUMERIC"),
    bigquery.SchemaField("line_item__sku",                      "STRING"),
    bigquery.SchemaField("line_item__title",                    "STRING"),
    bigquery.SchemaField("line_item__unfulfilled_quantity",     "BIGNUMERIC"),
    bigquery.SchemaField("line_item__variant_unit_cost",        "BIGNUMERIC"),
    bigquery.SchemaField("line_item__vendor",                   "STRING"),
    bigquery.SchemaField("order_cost_of_goods_sold",            "BIGNUMERIC"),
    bigquery.SchemaField("order_created_at",                    "STRING"),
    bigquery.SchemaField("order_current_subtotal_price",        "BIGNUMERIC"),
    bigquery.SchemaField("order_financial_status",              "STRING"),
    bigquery.SchemaField("order_fulfillment_status",            "STRING"),
    bigquery.SchemaField("order_gross_sales",                   "BIGNUMERIC"),
    bigquery.SchemaField("order_id",                            "STRING"),
    bigquery.SchemaField("order_net_payment",                   "BIGNUMERIC"),
    bigquery.SchemaField("order_net_sales",                     "BIGNUMERIC"),
    bigquery.SchemaField("order_product_price",                 "BIGNUMERIC"),
    bigquery.SchemaField("order_refunds",                       "STRING"),
    bigquery.SchemaField("order_refunds_subtotal",              "BIGNUMERIC"),
    bigquery.SchemaField("order_return_status",                 "STRING"),
    bigquery.SchemaField("order_shipping_price",                "BIGNUMERIC"),
    bigquery.SchemaField("order_total_discounts",               "BIGNUMERIC"),
    bigquery.SchemaField("order_total_price",                   "BIGNUMERIC"),
    bigquery.SchemaField("product_id",                          "STRING"),
    bigquery.SchemaField("product_inventory_quantity",          "BIGNUMERIC"),
    bigquery.SchemaField("product_price",                       "BIGNUMERIC"),
    bigquery.SchemaField("product_status",                      "STRING"),
    bigquery.SchemaField("product_tags",                        "STRING"),
    bigquery.SchemaField("product_title",                       "STRING"),
    bigquery.SchemaField("product_type",                        "STRING"),
    bigquery.SchemaField("product_variant_inventory_item_cost", "BIGNUMERIC"),
    bigquery.SchemaField("product_variant_price",               "BIGNUMERIC"),
    bigquery.SchemaField("product_variant_sku",                 "STRING"),
    bigquery.SchemaField("product_vendor",                      "STRING"),
    bigquery.SchemaField("source",                              "STRING"),
]

# =============================================
# ONE-STORE ORCHESTRATION
# =============================================
def run_one_store(store_cfg: Dict, start: str, end: str) -> str:
    store_url    = store_cfg["shop_url"]
    access_token = store_cfg["access_token"]
    account_name = store_cfg.get("account_name", store_url)

    product_cache = build_product_cache(store_url, access_token)
    rows = fetch_orders(store_url, access_token, account_name, start, end, product_cache)

    if not rows:
        raise ValueError(f"[{store_url}] No data returned for {start} → {end}")

    safe_name = store_url.replace(".", "_").replace("/", "_")
    path = os.path.join(RAW_DIR, f"shopify_{safe_name}_{start}_{end}.parquet")
    save_parquet(rows, path, store_url)
    return path

# =============================================
# MAIN
# =============================================
def main():
    # ✅ FIX 1: timezone-aware datetime
    yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    START = yesterday
    END   = yesterday

    paths: List[tuple] = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futures = {
            ex.submit(run_one_store, store_cfg, START, END): store_cfg["shop_url"]
            for store_cfg in SHOPIFY_STORES
        }
        for f in as_completed(futures):
            store_url = futures[f]
            try:
                p = f.result()
                paths.append((store_url, p))
                logger.info(f"[{store_url}] SUCCESS")
            except Exception as e:
                logger.error(f"[{store_url}] FAILED → {e}")
                raise

    credentials = service_account.Credentials.from_service_account_info(
        SERVICE_ACCOUNT_INFO,
        scopes=["https://www.googleapis.com/auth/cloud-platform"],
    )
    client   = bigquery.Client(project=BQ_PROJECT, credentials=credentials)
    table_id = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}"

    # ── BigQuery upload ──────────────────────────────────────────────────

    # Upload temp table data directly to main table (auto-creates on first run)
    cfg_main = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        schema=BQ_SCHEMA,
    )
    for store_url, p in paths:
        with open(p, "rb") as f:
            job = client.load_table_from_file(f, table_id, job_config=cfg_main)
            job.result()
        logger.info(f"[{store_url}] Uploaded to BQ -> {table_id}")

    logger.info("ALL DONE!")


if __name__ == "__main__":
    main()
