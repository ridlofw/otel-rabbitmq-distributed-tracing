"""
load_test.py — mengirim banyak request POST /orders untuk analisis tail latency.

Contoh:
    python scripts/load_test.py --label steady --n 100 --concurrency 1 --interval-ms 300
    python scripts/load_test.py --label burst  --n 100 --concurrency 20
    python scripts/load_test.py --label error  --n 5 --error-every 1

Setiap request dicatat (trace_id dari response, latensi HTTP, status) ke
results/data/requests_<label>.csv agar bisa dicocokkan dengan data Jaeger.
"""

from __future__ import annotations

import argparse
import csv
import os
import random
import time
from concurrent.futures import ThreadPoolExecutor

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "results", "data")
ITEMS = ["Buku Diktat Scalable", "Laptop", "Mouse Wireless", "Keyboard Mekanik", "Monitor 24 inch", "SSD 1TB"]


def build_order(label: str, i: int, error_every: int) -> dict:
    order = {
        "order_id": f"ORD-{label[:3].upper()}-{i:04d}",
        "item": random.choice(ITEMS),
        "amount": random.choice([150000, 250000, 750000, 1500000, 15000000]),
    }
    if error_every and i % error_every == 0:
        # bergantian: amount tidak valid / kegagalan downstream tersimulasi
        if (i // error_every) % 2:
            order["amount"] = 0
        else:
            order["simulate_error"] = True
    return order


def send(url: str, order: dict, label: str, i: int) -> dict:
    t0 = time.perf_counter()
    sent_at = time.time()
    try:
        r = requests.post(url, json=order, timeout=30)
        body = r.json()
        status = r.status_code
    except Exception as exc:  # noqa: BLE001
        body, status = {"error": str(exc)}, 0
    return {
        "label": label,
        "seq": i,
        "order_id": order["order_id"],
        "expect_error": bool(order.get("simulate_error") or order.get("amount") == 0),
        "http_status": status,
        "http_latency_ms": round((time.perf_counter() - t0) * 1000, 2),
        "sent_at_epoch": round(sent_at, 3),
        "trace_id": body.get("trace_id", ""),
        "message_id": body.get("message_id", ""),
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://127.0.0.1:8000/orders")
    p.add_argument("--label", required=True)
    p.add_argument("--n", type=int, default=100)
    p.add_argument("--concurrency", type=int, default=1)
    p.add_argument("--interval-ms", type=int, default=0, help="jeda antar request (mode sekuensial)")
    p.add_argument("--error-every", type=int, default=0, help="setiap request ke-k dibuat gagal (0 = tidak ada)")
    p.add_argument("--order-json", default="", help="payload tetap (JSON) untuk semua request")
    a = p.parse_args()

    os.makedirs(DATA_DIR, exist_ok=True)
    if a.order_json:
        import json
        orders = [(i, json.loads(a.order_json)) for i in range(1, a.n + 1)]
    else:
        orders = [(i, build_order(a.label, i, a.error_every)) for i in range(1, a.n + 1)]
    rows: list[dict] = []
    t_start = time.perf_counter()

    if a.concurrency <= 1:
        for i, o in orders:
            rows.append(send(a.url, o, a.label, i))
            if a.interval_ms:
                time.sleep(a.interval_ms / 1000)
    else:
        with ThreadPoolExecutor(max_workers=a.concurrency) as ex:
            rows = list(ex.map(lambda io: send(a.url, io[1], a.label, io[0]), orders))

    elapsed = time.perf_counter() - t_start
    out = os.path.join(DATA_DIR, f"requests_{a.label}.csv")
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)

    ok = sum(1 for r in rows if r["http_status"] == 202)
    print(f"[{a.label}] sent={len(rows)} accepted(202)={ok} elapsed={elapsed:.2f}s "
          f"throughput={len(rows) / elapsed:.1f} req/s -> {out}")


if __name__ == "__main__":
    main()
