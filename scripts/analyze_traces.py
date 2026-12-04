"""
analyze_traces.py â€” menarik trace dari Jaeger HTTP API lalu memverifikasi & menganalisis.

Yang dihitung:
  * Validasi hierarki: 1 trace = 3 span (SERVER -> PRODUCER -> CONSUMER), 2 service.
  * Durasi tiap span, queueing delay (CONSUMER.start - PRODUCER.end), end-to-end latency.
  * Persentil P50/P90/P95/P99 per skenario.
  * Korelasi log: trace_id & span_id pada results/logs/notification.jsonl vs Jaeger.
  * Skenario pembanding tanpa propagation (trace terputus).
  * Grafik PNG ke results/charts/.

Contoh:
    python scripts/analyze_traces.py --labels happy error steady burst --nopropagation-label nopropagation
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import statistics
from collections import defaultdict

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "results", "data")
CHART_DIR = os.path.join(ROOT, "results", "charts")
LOG_FILE = os.path.join(ROOT, "results", "logs", "notification.jsonl")
JAEGER = "http://localhost:16686"
RABBIT_API = "http://localhost:15672/api"


# --------------------------------------------------------------------------- #
# Utilitas
# --------------------------------------------------------------------------- #
def pct(values: list[float], p: float) -> float | None:
    """Persentil metode nearest-rank (umum dipakai untuk P95/P99 latensi)."""
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round(p / 100 * len(s) + 0.5)) - 1))
    return round(s[k], 2)


def describe(values: list[float]) -> dict:
    values = [v for v in values if v is not None]
    if not values:
        return {}
    return {
        "count": len(values),
        "min": round(min(values), 2),
        "mean": round(statistics.mean(values), 2),
        "p50": pct(values, 50),
        "p90": pct(values, 90),
        "p95": pct(values, 95),
        "p99": pct(values, 99),
        "max": round(max(values), 2),
    }


def tags_of(span: dict) -> dict:
    return {t["key"]: t["value"] for t in span.get("tags", [])}


def fetch_trace(trace_id: str) -> dict | None:
    r = requests.get(f"{JAEGER}/api/traces/{trace_id}", timeout=10)
    if r.status_code != 200:
        return None
    data = r.json().get("data") or []
    return data[0] if data else None


def read_csv(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path: str, rows: list[dict]) -> None:
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def load_logs() -> list[dict]:
    if not os.path.exists(LOG_FILE):
        return []
    out = []
    with open(LOG_FILE, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out


# --------------------------------------------------------------------------- #
# Analisis satu trace
# --------------------------------------------------------------------------- #
def analyze_trace(trace: dict) -> dict:
    procs = {pid: p["serviceName"] for pid, p in trace["processes"].items()}
    by_name = {}
    for s in trace["spans"]:
        by_name[s["operationName"]] = s

    root = by_name.get("POST /orders")
    pub = by_name.get("publish_order_created")
    con = by_name.get("process_notification")

    def parent_of(span):
        refs = [r for r in span.get("references", []) if r["refType"] == "CHILD_OF"]
        return refs[0]["spanID"] if refs else None

    kinds = {s["operationName"]: tags_of(s).get("span.kind") for s in trace["spans"]}
    hierarchy_ok = bool(
        root and pub and con
        and parent_of(root) is None
        and parent_of(pub) == root["spanID"]
        and parent_of(con) == pub["spanID"]
        and kinds.get("POST /orders") == "server"
        and kinds.get("publish_order_created") == "producer"
        and kinds.get("process_notification") == "consumer"
        and procs[root["processID"]] == "order-service"
        and procs[pub["processID"]] == "order-service"
        and procs[con["processID"]] == "notification-service"
    )

    row = {
        "trace_id": trace["traceID"],
        "consumer_instance": next((t["value"] for t in trace["processes"][con["processID"]].get("tags", [])
                                   if t["key"] == "service.instance.id"), "") if con else "",
        "n_spans": len(trace["spans"]),
        "n_services": len({procs[s["processID"]] for s in trace["spans"]}),
        "hierarchy_ok": hierarchy_ok,
        "root_ms": round(root["duration"] / 1000, 3) if root else None,
        "publish_ms": round(pub["duration"] / 1000, 3) if pub else None,
        "consumer_ms": round(con["duration"] / 1000, 3) if con else None,
        "queue_delay_ms": None,
        "queue_delay_attr_ms": None,
        "e2e_ms": None,
        "consumer_error": False,
        "consumer_span_id": con["spanID"] if con else "",
        "traceparent_header": "",
    }
    if pub and con:
        pub_end = pub["startTime"] + pub["duration"]
        row["queue_delay_ms"] = round((con["startTime"] - pub_end) / 1000, 3)
        t = tags_of(con)
        row["queue_delay_attr_ms"] = t.get("messaging.queue_delay_ms")
        row["consumer_error"] = t.get("otel.status_code") == "ERROR" or t.get("error") is True
        row["traceparent_header"] = t.get("messaging.header.traceparent", "")
    if root and con:
        row["e2e_ms"] = round((con["startTime"] + con["duration"] - root["startTime"]) / 1000, 3)
    return row


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--labels", nargs="+", default=["happy", "error", "steady", "burst"])
    ap.add_argument("--nopropagation-label", default="nopropagation")
    a = ap.parse_args()

    os.makedirs(CHART_DIR, exist_ok=True)
    logs = load_logs()
    logs_by_trace = defaultdict(list)
    for e in logs:
        if e.get("trace_id"):
            logs_by_trace[e["trace_id"]].append(e)

    summary: dict = {"scenarios": {}}
    all_rows: dict[str, list[dict]] = {}

    for label in a.labels:
        path = os.path.join(DATA_DIR, f"requests_{label}.csv")
        if not os.path.exists(path):
            print(f"[skip] {path} tidak ditemukan")
            continue
        reqs = read_csv(path)
        rows = []
        for rq in reqs:
            tr = fetch_trace(rq["trace_id"]) if rq["trace_id"] else None
            if not tr:
                rows.append({"label": label, "order_id": rq["order_id"], "trace_id": rq["trace_id"], "found": False})
                continue
            r = analyze_trace(tr)
            # korelasi log: log consumer dengan trace_id sama & span_id = span CONSUMER
            lg = [e for e in logs_by_trace.get(r["trace_id"], []) if e.get("service") == "notification-service"]
            r.update(
                {
                    "label": label,
                    "seq": int(rq["seq"]),
                    "order_id": rq["order_id"],
                    "expect_error": rq["expect_error"] == "True",
                    "http_status": int(rq["http_status"]),
                    "http_latency_ms": float(rq["http_latency_ms"]),
                    "found": True,
                    "log_found": bool(lg),
                    "log_level": lg[0]["level"] if lg else "",
                    "log_span_id": lg[0]["span_id"] if lg else "",
                    "log_match": bool(lg) and lg[0]["span_id"] == r["consumer_span_id"],
                }
            )
            rows.append(r)
        write_csv(os.path.join(DATA_DIR, f"traces_{label}.csv"), rows)
        all_rows[label] = rows

        found = [r for r in rows if r.get("found")]
        ok = [r for r in found if r["hierarchy_ok"]]
        succ = [r for r in ok if not r["consumer_error"]]
        summary["scenarios"][label] = {
            "requests": len(reqs),
            "traces_found": len(found),
            "traces_complete_3_spans": len(ok),
            "complete_ratio_pct": round(100 * len(ok) / len(reqs), 2) if reqs else 0,
            "consumer_errors": sum(1 for r in found if r.get("consumer_error")),
            "expected_errors": sum(1 for r in found if r.get("expect_error")),
            "log_correlation_match": sum(1 for r in found if r.get("log_match")),
            "http_latency_ms": describe([r["http_latency_ms"] for r in found]),
            "root_span_ms": describe([r["root_ms"] for r in ok]),
            "publish_span_ms": describe([r["publish_ms"] for r in ok]),
            "consumer_span_ms": describe([r["consumer_ms"] for r in succ]),
            "queue_delay_ms": describe([r["queue_delay_ms"] for r in ok]),
            "e2e_ms": describe([r["e2e_ms"] for r in succ]),
            "consumer_instances": dict(sorted(
                {i: sum(1 for r in found if r.get("consumer_instance") == i)
                 for i in {r.get("consumer_instance") for r in found}}.items())),
            "example": {k: found[0].get(k) for k in ("order_id", "trace_id", "consumer_span_id", "traceparent_header",
                                                     "log_span_id")} if found else {},
        }
        s = summary["scenarios"][label]
        print(f"[{label}] traces={s['traces_found']}/{s['requests']} complete={s['traces_complete_3_spans']} "
              f"errors={s['consumer_errors']} log_match={s['log_correlation_match']}")

    # ---------------- Skenario pembanding tanpa propagation ---------------- #
    np_path = os.path.join(DATA_DIR, f"requests_{a.nopropagation_label}.csv")
    if os.path.exists(np_path):
        reqs = read_csv(np_path)
        np_rows = []
        for rq in reqs:
            tr = fetch_trace(rq["trace_id"])
            producer_spans = len(tr["spans"]) if tr else 0
            has_consumer = bool(tr) and any(s["operationName"] == "process_notification" for s in tr["spans"])
            lg = [e for e in logs if e.get("service") == "notification-service"
                  and (e.get("data") or {}).get("order_id") == rq["order_id"]]
            consumer_trace_id = lg[-1]["trace_id"] if lg else ""
            ctr = fetch_trace(consumer_trace_id) if consumer_trace_id else None
            np_rows.append(
                {
                    "order_id": rq["order_id"],
                    "producer_trace_id": rq["trace_id"],
                    "producer_trace_spans": producer_spans,
                    "producer_trace_has_consumer": has_consumer,
                    "consumer_trace_id": consumer_trace_id,
                    "consumer_trace_spans": len(ctr["spans"]) if ctr else 0,
                    "same_trace": consumer_trace_id == rq["trace_id"],
                }
            )
        write_csv(os.path.join(DATA_DIR, f"traces_{a.nopropagation_label}.csv"), np_rows)
        summary["no_propagation"] = {
            "requests": len(np_rows),
            "broken_traces": sum(1 for r in np_rows if not r["same_trace"] and not r["producer_trace_has_consumer"]),
            "example": np_rows[0] if np_rows else {},
        }
        print(f"[{a.nopropagation_label}] broken={summary['no_propagation']['broken_traces']}/{len(np_rows)}")

    # ---------------- Statistik antrean RabbitMQ ---------------- #
    try:
        qs = requests.get(f"{RABBIT_API}/queues", auth=("guest", "guest"), timeout=5).json()
        summary["rabbitmq_queues"] = {
            q["name"]: {"messages": q.get("messages", 0), "consumers": q.get("consumers", 0),
                        "arguments": q.get("arguments", {})}
            for q in qs
        }
    except Exception as exc:  # noqa: BLE001
        summary["rabbitmq_queues"] = {"error": str(exc)}

    with open(os.path.join(DATA_DIR, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    make_charts(all_rows)
    export_latex_numbers(summary)
    export_latex_tables(all_rows)
    print("summary ->", os.path.join(DATA_DIR, "summary.json"))


def export_latex_tables(all_rows: dict[str, list[dict]]) -> None:
    """Tabel contoh korelasi log & daftar pesan gagal untuk laporan."""
    out_dir = os.path.join(ROOT, "report", "generated")
    os.makedirs(out_dir, exist_ok=True)
    tt = lambda s: r"\texttt{" + str(s).replace("_", r"\_") + "}"  # noqa: E731

    # korelasi log: 2 baris pertama dari tiap skenario
    rows = []
    for label in ("happy", "error", "steady", "burst", "burst3"):
        for r in [x for x in all_rows.get(label, []) if x.get("found")][:2]:
            ok = r"\textcolor{okgreen}{\faCheck}" if r["log_match"] else r"\textcolor{errred}{\faTimes}"
            rows.append(" & ".join([label, tt(r["order_id"]), tt(r["trace_id"][:16] + "..."),
                                    tt(r["consumer_span_id"]), tt(r["log_span_id"]), r["log_level"], ok]) + r" \\")
    with open(os.path.join(out_dir, "corr_table.tex"), "w", encoding="utf-8") as f:
        f.write("\n".join(rows) + "\n")

    # daftar pesan gagal (S2)
    rows = []
    for r in [x for x in all_rows.get("error", []) if x.get("found")]:
        status = r"\textcolor{errred}{ERROR}" if r["consumer_error"] else "OK"
        rows.append(" & ".join([tt(r["order_id"]), tt(r["trace_id"]), str(r["n_spans"]), status,
                                tt(r["consumer_span_id"])]) + r" \\")
    with open(os.path.join(out_dir, "error_table.tex"), "w", encoding="utf-8") as f:
        f.write("\n".join(rows) + "\n")


# --------------------------------------------------------------------------- #
# Ekspor angka ke LaTeX (report/generated/numbers.tex)
# --------------------------------------------------------------------------- #
def _fmt(v) -> str:
    """Format angka gaya Indonesia: 13.955,98"""
    if isinstance(v, bool) or v is None:
        return str(v)
    if isinstance(v, int):
        return f"{v:,}".replace(",", ".")
    if isinstance(v, float):
        s = f"{v:,.2f}"
        return s.replace(",", "X").replace(".", ",").replace("X", ".")
    return str(v).replace("_", r"\_")


def export_latex_numbers(summary: dict) -> None:
    out_dir = os.path.join(ROOT, "report", "generated")
    os.makedirs(out_dir, exist_ok=True)
    lines = ["% File ini DIHASILKAN OTOMATIS oleh scripts/analyze_traces.py â€” jangan diedit manual.",
             r"\providecommand{\defval}[2]{\expandafter\def\csname v@#1\endcsname{#2}}",
             r"\providecommand{\val}[1]{\csname v@#1\endcsname}"]

    def walk(prefix: str, obj) -> None:
        if isinstance(obj, dict):
            for k, v in obj.items():
                walk(f"{prefix}/{k}" if prefix else str(k), v)
        elif not isinstance(obj, list):
            lines.append(rf"\defval{{{prefix}}}{{{_fmt(obj)}}}")

    walk("", {"s": summary.get("scenarios", {}), "np": summary.get("no_propagation", {}),
              "q": {k: {"messages": v.get("messages")} for k, v in summary.get("rabbitmq_queues", {}).items()
                    if isinstance(v, dict)}})
    # jumlah instance consumer yang aktif di tiap skenario
    for label, s in summary.get("scenarios", {}).items():
        lines.append(rf"\defval{{s/{label}/n_instances}}{{{len(s.get('consumer_instances', {}))}}}")
    # total seluruh skenario utama
    sc = summary.get("scenarios", {}).values()
    lines.append(rf"\defval{{t/requests}}{{{_fmt(sum(s['requests'] for s in sc))}}}")
    lines.append(rf"\defval{{t/complete}}{{{_fmt(sum(s['traces_complete_3_spans'] for s in sc))}}}")
    lines.append(rf"\defval{{t/log_match}}{{{_fmt(sum(s['log_correlation_match'] for s in sc))}}}")
    lines.append(rf"\defval{{t/errors}}{{{_fmt(sum(s['consumer_errors'] for s in sc))}}}")
    # rasio penurunan P99 burst -> burst3
    try:
        b, b3 = summary["scenarios"]["burst"], summary["scenarios"]["burst3"]
        lines.append(rf"\defval{{x/p99_speedup}}{{{_fmt(round(b['e2e_ms']['p99'] / b3['e2e_ms']['p99'], 2))}}}")
        lines.append(rf"\defval{{x/qd_share_burst}}{{{_fmt(round(100 * b['queue_delay_ms']['mean'] / b['e2e_ms']['mean'], 2))}}}")
    except (KeyError, ZeroDivisionError, TypeError):
        pass
    # bagian-bagian header traceparent contoh S1 (happy path)
    tp = summary.get("scenarios", {}).get("happy", {}).get("example", {}).get("traceparent_header", "")
    if tp.count("-") == 3:
        for name, part in zip(("tp_version", "tp_trace", "tp_parent", "tp_flags"), tp.split("-")):
            lines.append(rf"\defval{{x/{name}}}{{{part}}}")
    # estimasi waktu pengurasan antrean: N * rata-rata waktu proses / jumlah consumer  (detik)
    for label in ("burst", "burst3"):
        s = summary.get("scenarios", {}).get(label)
        if s and s.get("consumer_span_ms"):
            c = max(1, len(s.get("consumer_instances", {})))
            est = s["requests"] * s["consumer_span_ms"]["mean"] / c / 1000
            lines.append(rf"\defval{{x/drain_{label}}}{{{_fmt(round(est, 2))}}}")
            lines.append(rf"\defval{{x/maxqd_{label}}}{{{_fmt(round(s['queue_delay_ms']['max'] / 1000, 2))}}}")
            lines.append(rf"\defval{{x/maxe2e_{label}}}{{{_fmt(round(s['e2e_ms']['max'] / 1000, 2))}}}")
    with open(os.path.join(out_dir, "numbers.tex"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


# --------------------------------------------------------------------------- #
# Grafik
# --------------------------------------------------------------------------- #
SCEN = {  # label -> (nama tampilan, warna)
    "steady": ("Steady (1 consumer)", "#0a3d7a"),
    "burst": ("Burst (1 consumer)", "#e0a526"),
    "burst3": ("Burst (3 consumer)", "#1e8449"),
}


def make_charts(all_rows: dict[str, list[dict]]) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FuncFormatter

    plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False,
                         "axes.grid": True, "grid.alpha": 0.3, "figure.dpi": 160, "font.family": "DejaVu Sans"})
    BLUE, GOLD, GREY = "#0a3d7a", "#e0a526", "#7f8c8d"
    msfmt = FuncFormatter(lambda v, _: f"{v:,.0f}".replace(",", "."))

    def ok_rows(label):
        return sorted([r for r in all_rows.get(label, []) if r.get("found") and r["hierarchy_ok"]
                       and not r["consumer_error"]], key=lambda r: r["seq"])

    rows_by = {k: ok_rows(k) for k in SCEN if ok_rows(k)}

    # 1. Komposisi latensi per pesan (queue delay vs processing)
    ymax = max((max(r["e2e_ms"] for r in rows) for k, rows in rows_by.items() if k != "steady"), default=None)
    for label, rows in rows_by.items():
        name = SCEN[label][0]
        x = [r["seq"] for r in rows]
        fig, ax = plt.subplots(figsize=(8, 3.4))
        ax.stackplot(x, [max(r["queue_delay_ms"], 0) for r in rows], [r["consumer_ms"] for r in rows],
                     labels=["Queueing delay (menunggu di antrean)", "Processing time (span CONSUMER)"],
                     colors=[GOLD, BLUE], alpha=0.85)
        if label != "steady" and ymax:
            ax.set_ylim(0, ymax * 1.05)       # skala sama agar burst vs burst3 bisa dibandingkan
        ax.yaxis.set_major_formatter(msfmt)
        ax.set_xlabel("Urutan request")
        ax.set_ylabel("Waktu (ms)")
        ax.set_title(f"Komposisi latensi per pesan \u2014 {name}")
        ax.legend(loc="upper left", frameon=False)
        fig.tight_layout()
        fig.savefig(os.path.join(CHART_DIR, f"latency_composition_{label}.png"))
        plt.close(fig)

    # 2. Perbandingan persentil antar skenario
    if len(rows_by) >= 2:
        metrics = [("e2e_ms", "End-to-end"), ("queue_delay_ms", "Queueing delay"), ("consumer_ms", "Processing (CONSUMER)")]
        ps = ["p50", "p95", "p99"]
        n = len(rows_by)
        w = 0.8 / n
        fig, axes = plt.subplots(1, 3, figsize=(11, 3.6))
        for ax, (key, title) in zip(axes, metrics):
            for j, (label, rows) in enumerate(rows_by.items()):
                vals = [max(pct([r[key] for r in rows], int(p[1:])), 0.1) for p in ps]
                ax.bar([i + (j - (n - 1) / 2) * w for i in range(len(ps))], vals, width=w,
                       color=SCEN[label][1], label=SCEN[label][0])
            ax.set_xticks(range(len(ps)), [p.upper() for p in ps])
            ax.set_title(title)
            if key != "consumer_ms":
                ax.set_yscale("log")
                ax.set_ylabel("ms (skala log)")
            else:
                ax.set_ylabel("ms")
            ax.yaxis.set_major_formatter(msfmt)
        handles, labels_ = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels_, loc="lower center", ncol=n, frameon=False, fontsize=9)
        fig.suptitle("Persentil latensi per skenario")
        fig.tight_layout(rect=(0, 0.08, 1, 1))
        fig.savefig(os.path.join(CHART_DIR, "percentiles_comparison.png"))
        plt.close(fig)

    # 3. CDF end-to-end latency
    if rows_by:
        fig, ax = plt.subplots(figsize=(8, 3.6))
        for label, rows in rows_by.items():
            v = sorted(r["e2e_ms"] for r in rows)
            ax.plot(v, [(i + 1) / len(v) for i in range(len(v))], color=SCEN[label][1], lw=2, label=SCEN[label][0])
            ax.axvline(pct(v, 99), color=SCEN[label][1], ls=":", lw=1)
        ax.axhline(0.95, color=GREY, ls="--", lw=0.8)
        ax.axhline(0.99, color=GREY, ls=":", lw=0.8)
        ax.text(ax.get_xlim()[0] * 1.05 if ax.get_xlim()[0] > 0 else 60, 0.955, "P95", color=GREY, fontsize=8)
        ax.set_xscale("log")
        ax.xaxis.set_major_formatter(msfmt)
        ax.set_xlabel("End-to-end latency (ms, skala log)")
        ax.set_ylabel("Proporsi pesan (CDF)")
        ax.set_title("CDF end-to-end latency (garis titik vertikal = P99 tiap skenario)")
        ax.legend(frameon=False, loc="lower right")
        fig.tight_layout()
        fig.savefig(os.path.join(CHART_DIR, "cdf_e2e.png"))
        plt.close(fig)

    # 4. HTTP response latency vs end-to-end (bukti non-blocking)
    if "burst" in rows_by:
        rows = rows_by["burst"]
        fig, ax = plt.subplots(figsize=(7, 3.4))
        data = [[r["http_latency_ms"] for r in rows], [r["e2e_ms"] for r in rows]]
        bp = ax.boxplot(data, patch_artist=True, widths=0.5)
        ax.set_xticks([1, 2], ["Respons HTTP diterima client", "Pesan selesai diproses Consumer"])
        for patch, c in zip(bp["boxes"], (BLUE, GOLD)):
            patch.set_facecolor(c)
            patch.set_alpha(0.8)
        ax.set_yscale("log")
        ax.yaxis.set_major_formatter(msfmt)
        ax.set_ylabel("ms sejak request dikirim (log)")
        ax.set_title("Skenario burst: client dibalas cepat, pemrosesan asinkron berlanjut")
        fig.tight_layout()
        fig.savefig(os.path.join(CHART_DIR, "http_vs_e2e_burst.png"))
        plt.close(fig)

    # 5. Distribusi durasi tiap span (steady vs burst)
    if "steady" in rows_by and "burst" in rows_by:
        fig, axes = plt.subplots(1, 3, figsize=(10, 3.2))
        for ax, (key, title) in zip(axes, [("root_ms", "POST /orders (SERVER)"),
                                           ("publish_ms", "publish_order_created (PRODUCER)"),
                                           ("consumer_ms", "process_notification (CONSUMER)")]):
            data = [[r[key] for r in rows_by["steady"]], [r[key] for r in rows_by["burst"]]]
            bp = ax.boxplot(data, patch_artist=True, widths=0.55)
            for patch, c in zip(bp["boxes"], (BLUE, GOLD)):
                patch.set_facecolor(c)
                patch.set_alpha(0.8)
            ax.set_xticks([1, 2], ["Steady", "Burst"])
            ax.set_title(title, fontsize=9)
            ax.set_ylabel("ms")
        fig.suptitle("Distribusi durasi span: steady vs burst")
        fig.tight_layout()
        fig.savefig(os.path.join(CHART_DIR, "span_durations.png"))
        plt.close(fig)

    # 6. Pembagian beban antar instance consumer (burst3)
    if "burst3" in rows_by:
        counts = defaultdict(int)
        for r in all_rows["burst3"]:
            if r.get("found"):
                counts[r.get("consumer_instance") or "?"] += 1
        names = sorted(counts)
        fig, ax = plt.subplots(figsize=(6, 2.8))
        ax.barh([f"instance #{i + 1}\n({n.split('-')[-1] if '-' in n else n})" for i, n in enumerate(names)],
                [counts[n] for n in names], color=["#1e8449", "#27ae60", "#58d68d"][: len(names)])
        for i, n in enumerate(names):
            ax.text(counts[n] + 0.5, i, str(counts[n]), va="center")
        ax.set_xlabel("Jumlah pesan yang diproses")
        ax.set_title("Competing consumers: pembagian pesan antar 3 instance")
        fig.tight_layout()
        fig.savefig(os.path.join(CHART_DIR, "consumer_instances_burst3.png"))
        plt.close(fig)


if __name__ == "__main__":
    main()
