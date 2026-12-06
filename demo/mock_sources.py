"""Fake enterprise sources: e-commerce, payments, external FX API and WMS over HTTP, plus a CRM database file.

Run the APIs with:  uvicorn demo.mock_sources:app --port 9000
Data is seeded, so every call returns the same records.
"""
import json
import tempfile
from datetime import datetime, timedelta
from functools import cache
from pathlib import Path
from random import Random

import duckdb
from fastapi import FastAPI, HTTPException

BASE = datetime(2026, 11, 1)
REGIONS = {"na": "USD", "eu": "EUR", "apac": "INR", "latam": "BRL", "mea": "AED"}
FX_TO_USD = {"USD": 1.0, "EUR": 1.08, "INR": 0.012, "BRL": 0.19, "AED": 0.27}
ROUTES = {
    "ecommerce": ["orders", "order_items", "products"],
    "payments": ["payments", "refunds"],
    "external": ["fx_rates"],
    "wms": ["inventory", "shipments"],
}


@cache
def dataset() -> dict[str, list[dict]]:
    rng = Random(42)
    customers = [
        {
            "customer_id": f"C{i:04d}",
            "name": f"Customer {i}",
            "email": f"customer{i}@example.com",
            "region": rng.choice(list(REGIONS)),
            "tier": rng.choice(["bronze", "silver", "gold"]),
            "signup_date": (BASE - timedelta(days=rng.randint(30, 900))).date().isoformat(),
        }
        for i in range(1, 201)
    ]
    products = [
        {
            "product_id": f"P{i:03d}",
            "name": f"Product {i}",
            "category": rng.choice(["electronics", "home", "apparel", "toys", "grocery"]),
            "unit_price_usd": round(rng.uniform(5, 500), 2),
        }
        for i in range(1, 41)
    ]
    orders, items, payments, refunds, shipments = [], [], [], [], []
    for i in range(1, 1501):
        customer = rng.choice(customers)
        currency = REGIONS[customer["region"]]
        created = BASE + timedelta(minutes=rng.randint(0, 30 * 24 * 60))
        status = rng.choices(["placed", "shipped", "delivered", "cancelled"], weights=[15, 25, 55, 5])[0]
        order_id = f"O{i:05d}"
        orders.append({"order_id": order_id, "customer_id": customer["customer_id"], "status": status,
                       "currency": currency, "created_at": created.isoformat()})
        total = 0.0
        for product in rng.sample(products, rng.randint(1, 4)):
            quantity, price = rng.randint(1, 3), round(product["unit_price_usd"] / FX_TO_USD[currency], 2)
            items.append({"order_id": order_id, "product_id": product["product_id"], "quantity": quantity, "unit_price": price})
            total += quantity * price
        if status != "cancelled":
            payment_id = f"PAY{i:05d}"
            payments.append({"payment_id": payment_id, "order_id": order_id, "amount": round(total, 2), "currency": currency,
                             "method": rng.choice(["card", "wallet", "bank_transfer"]),
                             "status": "failed" if rng.random() < 0.03 else "captured",
                             "paid_at": (created + timedelta(minutes=rng.randint(1, 30))).isoformat()})
            if rng.random() < 0.03:
                refunds.append({"refund_id": f"R{i:05d}", "payment_id": payment_id, "amount": round(total / 2, 2),
                                "created_at": (created + timedelta(days=rng.randint(2, 20))).isoformat()})
        if status in ("shipped", "delivered"):
            shipped = created + timedelta(hours=rng.randint(4, 72))
            delivered = shipped + timedelta(hours=rng.randint(24, 240))
            shipments.append({"shipment_id": f"S{i:05d}", "order_id": order_id, "warehouse": f"WH-{customer['region'].upper()}",
                              "carrier": rng.choice(["dhl", "fedex", "ups", "local"]), "shipped_at": shipped.isoformat(),
                              "delivered_at": delivered.isoformat() if status == "delivered" else None})
    inventory = [
        {"product_id": p["product_id"], "warehouse": f"WH-{r.upper()}", "on_hand": rng.randint(0, 500), "reorder_point": rng.randint(20, 100)}
        for p in products for r in REGIONS
    ]
    fx_rates = [{"currency": c, "rate_to_usd": rate, "as_of": BASE.date().isoformat()} for c, rate in FX_TO_USD.items()]
    return {"customers": customers, "products": products, "orders": orders, "order_items": items, "payments": payments,
            "refunds": refunds, "fx_rates": fx_rates, "inventory": inventory, "shipments": shipments}


app = FastAPI(title="DataSentinel mock sources")


@app.get("/{system}/{resource}")
def get_resource(system: str, resource: str) -> list[dict]:
    if resource not in ROUTES.get(system, []):
        raise HTTPException(404, f"no resource {system}/{resource}")
    return dataset()[resource]


def build_crm(path: Path) -> None:
    """Write the CRM 'operational database' with a customers table."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", suffix=".json") as f:
        json.dump(dataset()["customers"], f)
        f.flush()
        with duckdb.connect(str(path)) as con:
            con.execute("CREATE OR REPLACE TABLE customers AS SELECT * FROM read_json_auto(?)", [f.name])
