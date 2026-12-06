"""Generate the 50 demo pipelines and the CRM database.

    python -m demo.generate [--pipelines pipelines] [--crm data/crm.duckdb] [--api http://localhost:9000]

9 raw ingestion pipelines (5 source systems) -> 9 staging -> 7 global marts -> 25 regional marts.
"""
import argparse
from pathlib import Path

import yaml

from demo.mock_sources import REGIONS, build_crm

RAW = {  # name: (system, owner, criticality)
    "customers": ("crm", "crm-team", "high"),
    "orders": ("ecommerce", "commerce-team", "high"),
    "order_items": ("ecommerce", "commerce-team", "high"),
    "products": ("ecommerce", "commerce-team", "medium"),
    "payments": ("payments", "finance-team", "high"),
    "refunds": ("payments", "finance-team", "medium"),
    "fx_rates": ("external", "finance-team", "high"),
    "inventory": ("wms", "ops-team", "medium"),
    "shipments": ("wms", "ops-team", "medium"),
}

KEY = {"type": "VARCHAR", "not_null": True, "unique": True}
REF = {"type": "VARCHAR", "not_null": True}
TEXT = {"type": "VARCHAR"}
MONEY = {"type": "DOUBLE", "not_null": True, "min": 0}
TS = {"type": "TIMESTAMP", "not_null": True}
CONTRACTS = {  # pipeline id: expected columns (DuckDB types) and rules; checked on every batch before it is loaded
    "raw_customers": {"customer_id": KEY, "name": TEXT, "email": REF, "region": {**REF, "accepted": list(REGIONS)},
                      "tier": {**REF, "accepted": ["bronze", "silver", "gold"]}, "signup_date": {"type": "DATE", "not_null": True}},
    "raw_orders": {"order_id": KEY, "customer_id": REF, "status": {**REF, "accepted": ["placed", "shipped", "delivered", "cancelled"]},
                   "currency": REF, "created_at": TS},
    "raw_order_items": {"order_id": REF, "product_id": REF, "quantity": {"type": "BIGINT", "not_null": True, "min": 1}, "unit_price": MONEY},
    "raw_products": {"product_id": KEY, "name": TEXT, "category": TEXT, "unit_price_usd": MONEY},
    "raw_payments": {"payment_id": KEY, "order_id": REF, "amount": MONEY, "currency": REF,
                     "method": {**REF, "accepted": ["card", "wallet", "bank_transfer"]},
                     "status": {**REF, "accepted": ["captured", "failed"]}, "paid_at": TS},
    "raw_refunds": {"refund_id": KEY, "payment_id": REF, "amount": MONEY, "created_at": TS},
    "raw_fx_rates": {"currency": KEY, "rate_to_usd": {**MONEY, "min": 0.000001}, "as_of": {"type": "DATE", "not_null": True}},
    "raw_inventory": {"product_id": REF, "warehouse": REF, "on_hand": {"type": "BIGINT", "not_null": True, "min": 0},
                      "reorder_point": {"type": "BIGINT", "not_null": True, "min": 0}},
    "raw_shipments": {"shipment_id": KEY, "order_id": REF, "warehouse": REF, "carrier": TEXT, "shipped_at": TS,
                      "delivered_at": {"type": "TIMESTAMP"}},
    "fct_orders": {"order_id": KEY, "customer_id": REF, "region": REF, "amount_local": MONEY, "amount_usd": MONEY},
}

STAGING = {  # name: select list; every staging model dedupes or casts its raw table
    "customers": "customer_id, name, lower(email) AS email, region, tier, CAST(signup_date AS DATE) AS signup_date",
    "orders": "order_id, customer_id, status, currency, CAST(created_at AS TIMESTAMP) AS created_at",
    "order_items": "order_id, product_id, CAST(quantity AS INTEGER) AS quantity, CAST(unit_price AS DOUBLE) AS unit_price",
    "products": "product_id, name, category, CAST(unit_price_usd AS DOUBLE) AS unit_price_usd",
    "payments": "payment_id, order_id, CAST(amount AS DOUBLE) AS amount, currency, method, status, CAST(paid_at AS TIMESTAMP) AS paid_at",
    "refunds": "refund_id, payment_id, CAST(amount AS DOUBLE) AS amount, CAST(created_at AS TIMESTAMP) AS created_at",
    "fx_rates": "currency, CAST(rate_to_usd AS DOUBLE) AS rate_to_usd, CAST(as_of AS DATE) AS as_of",
    "inventory": "product_id, warehouse, CAST(on_hand AS INTEGER) AS on_hand, CAST(reorder_point AS INTEGER) AS reorder_point",
    "shipments": "shipment_id, order_id, warehouse, carrier, CAST(shipped_at AS TIMESTAMP) AS shipped_at, CAST(delivered_at AS TIMESTAMP) AS delivered_at",
}
STAGING_KEY = {"customers": "customer_id", "orders": "order_id", "payments": "payment_id", "refunds": "refund_id", "shipments": "shipment_id"}

MARTS = {  # name: (depends_on, owner, criticality, sql)
    "fct_orders": (["stg_orders", "stg_order_items", "stg_customers", "stg_fx_rates"], "analytics-team", "high", """
SELECT o.order_id, o.customer_id, c.region, o.status, o.currency, o.created_at,
       sum(i.quantity * i.unit_price) AS amount_local,
       sum(i.quantity * i.unit_price) * any_value(fx.rate_to_usd) AS amount_usd
FROM staging.orders o
JOIN staging.order_items i USING (order_id)
JOIN staging.customers c USING (customer_id)
JOIN staging.fx_rates fx USING (currency)
GROUP BY ALL"""),
    "revenue_daily": (["fct_orders"], "analytics-team", "high", """
SELECT CAST(created_at AS DATE) AS day, count(*) AS orders, round(sum(amount_usd), 2) AS revenue_usd
FROM marts.fct_orders
WHERE status <> 'cancelled'
GROUP BY 1"""),
    "customer_360": (["stg_customers", "fct_orders"], "analytics-team", "medium", """
SELECT c.customer_id, c.region, c.tier, count(o.order_id) AS orders,
       coalesce(sum(o.amount_usd), 0) AS lifetime_usd, max(o.created_at) AS last_order_at
FROM staging.customers c
LEFT JOIN marts.fct_orders o ON o.customer_id = c.customer_id AND o.status <> 'cancelled'
GROUP BY ALL"""),
    "product_sales": (["stg_order_items", "stg_products", "fct_orders"], "analytics-team", "medium", """
SELECT p.product_id, p.category, sum(i.quantity) AS units,
       round(sum(i.quantity * i.unit_price * o.amount_usd / o.amount_local), 2) AS revenue_usd
FROM staging.order_items i
JOIN staging.products p USING (product_id)
JOIN marts.fct_orders o USING (order_id)
WHERE o.status <> 'cancelled'
GROUP BY ALL"""),
    "payment_reconciliation": (["fct_orders", "stg_payments", "stg_refunds"], "finance-team", "high", """
WITH paid AS (
    SELECT order_id, sum(amount) AS paid FROM staging.payments WHERE status = 'captured' GROUP BY 1
), refunded AS (
    SELECT p.order_id, sum(r.amount) AS refunded FROM staging.refunds r JOIN staging.payments p USING (payment_id) GROUP BY 1
)
SELECT o.order_id, o.amount_local, coalesce(paid.paid, 0) AS paid, coalesce(refunded.refunded, 0) AS refunded,
       abs(o.amount_local - coalesce(paid.paid, 0)) > 0.01 AS mismatch
FROM marts.fct_orders o
LEFT JOIN paid USING (order_id)
LEFT JOIN refunded USING (order_id)
WHERE o.status <> 'cancelled'"""),
    "inventory_health": (["stg_inventory", "stg_products"], "ops-team", "medium", """
SELECT i.product_id, p.category, i.warehouse, i.on_hand, i.reorder_point, i.on_hand < i.reorder_point AS needs_reorder
FROM staging.inventory i
JOIN staging.products p USING (product_id)"""),
    "shipment_sla": (["stg_shipments"], "ops-team", "medium", """
SELECT warehouse, carrier, count(*) AS shipments,
       round(avg(date_diff('hour', shipped_at, delivered_at)), 1) AS avg_delivery_hours,
       round(avg(CASE WHEN date_diff('hour', shipped_at, delivered_at) <= 120 THEN 1.0 ELSE 0.0 END), 3) AS on_time_rate
FROM staging.shipments
WHERE delivered_at IS NOT NULL
GROUP BY ALL"""),
}

REGIONAL = {  # name: (depends_on, sql template with {region} / {warehouse})
    "revenue_daily": (["fct_orders"], """
SELECT CAST(created_at AS DATE) AS day, count(*) AS orders, round(sum(amount_usd), 2) AS revenue_usd
FROM marts.fct_orders
WHERE status <> 'cancelled' AND region = '{region}'
GROUP BY 1"""),
    "orders_by_status": (["fct_orders"], """
SELECT status, count(*) AS orders, round(sum(amount_usd), 2) AS amount_usd
FROM marts.fct_orders
WHERE region = '{region}'
GROUP BY 1"""),
    "customer_ltv": (["customer_360"], """
SELECT tier, count(*) AS customers, round(avg(lifetime_usd), 2) AS avg_lifetime_usd
FROM marts.customer_360
WHERE region = '{region}'
GROUP BY 1"""),
    "top_products": (["stg_order_items", "fct_orders"], """
SELECT i.product_id, round(sum(i.quantity * i.unit_price * o.amount_usd / o.amount_local), 2) AS revenue_usd
FROM staging.order_items i
JOIN marts.fct_orders o USING (order_id)
WHERE o.status <> 'cancelled' AND o.region = '{region}'
GROUP BY 1
ORDER BY revenue_usd DESC
LIMIT 10"""),
    "shipment_sla": (["stg_shipments"], """
SELECT carrier, count(*) AS shipments,
       round(avg(date_diff('hour', shipped_at, delivered_at)), 1) AS avg_delivery_hours
FROM staging.shipments
WHERE delivered_at IS NOT NULL AND warehouse = '{warehouse}'
GROUP BY 1"""),
}


def pipelines(crm_path: Path, api_base: str) -> list[dict]:
    out = []
    for name, (system, owner, criticality) in RAW.items():
        if system == "crm":
            source = {"type": "duckdb", "path": str(crm_path), "query": f"SELECT * FROM {name}"}
        else:
            source = {"type": "rest_api", "url": f"{api_base}/{system}/{name}"}
        out.append({"id": f"raw_{name}", "source": source, "target": f"raw.{name}", "owner": owner, "criticality": criticality})
    for name, columns in STAGING.items():
        sql = f"SELECT {columns}\nFROM raw.{name}"
        if key := STAGING_KEY.get(name):
            sql += f"\nQUALIFY row_number() OVER (PARTITION BY {key}) = 1"
        owner, criticality = RAW[name][1:]
        out.append({"id": f"stg_{name}", "source": {"type": "warehouse"}, "depends_on": [f"raw_{name}"],
                    "transform": sql, "target": f"staging.{name}", "owner": owner, "criticality": criticality})
    for name, (deps, owner, criticality, sql) in MARTS.items():
        out.append({"id": name, "source": {"type": "warehouse"}, "depends_on": deps, "transform": sql.strip(),
                    "target": f"marts.{name}", "owner": owner, "criticality": criticality})
    for name, (deps, sql) in REGIONAL.items():
        for region in REGIONS:
            out.append({"id": f"{name}_{region}", "source": {"type": "warehouse"}, "depends_on": deps,
                        "transform": sql.strip().format(region=region, warehouse=f"WH-{region.upper()}"),
                        "target": f"marts.{name}_{region}", "owner": "analytics-team", "criticality": "low"})
    for p in out:
        if p["id"] in CONTRACTS:
            p["contract"] = {"columns": CONTRACTS[p["id"]]}
    return out


class Dumper(yaml.SafeDumper):
    def ignore_aliases(self, data):  # write shared contract specs out in full, not as &id001 anchors
        return True


def _str(dumper, s):  # multi-line SQL as readable YAML blocks
    return dumper.represent_scalar("tag:yaml.org,2002:str", s, style="|" if "\n" in s else None)


Dumper.add_representer(str, _str)


def generate(pipelines_dir: Path, crm_path: Path, api_base: str) -> int:
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    build_crm(crm_path)
    defs = pipelines(crm_path, api_base)
    for p in defs:
        (pipelines_dir / f"{p['id']}.yaml").write_text(yaml.dump(p, Dumper=Dumper, sort_keys=False))
    return len(defs)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipelines", default="pipelines", type=Path)
    parser.add_argument("--crm", default="data/crm.duckdb", type=Path)
    parser.add_argument("--api", default="http://localhost:9000")
    args = parser.parse_args()
    print(f"wrote {generate(args.pipelines, args.crm, args.api)} pipelines to {args.pipelines}/")
