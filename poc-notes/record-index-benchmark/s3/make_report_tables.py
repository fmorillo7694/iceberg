#!/usr/bin/env python3
"""POC: builds the tables and the CDF SVG of the S3 record index report from the result JSON.

usage: make_report_tables.py RESULTS_DIR LOCAL_RESULTS_DIR > tables.md
RESULTS_DIR holds s3/*-u50k.json and A-*-u50k.json; LOCAL_RESULTS_DIR is poc-notes/.../results.
Prices: eu-west-3 list price from the AWS Price List API, 2026-12-23.
"""
import json
import math
import sys
from pathlib import Path

GET_PER_REQ = 0.0042 / 10_000  # GET and all other requests
PUT_PER_REQ = 0.0053 / 1_000  # PUT, COPY, POST, LIST
EGRESS_PER_GB = 0.09
GB = 1024**3

res = Path(sys.argv[1])
local = Path(sys.argv[2])


def load(path):
    return json.loads(path.read_text())


def n(x, d=0):
    return f"{x:,.{d}f}"


def us(ns):
    return ns / 1000.0


def reqs(phase):
    r = phase.get("s3Requests", {})
    other = sum(v for k, v in r.items() if k not in ("PutObject",))
    return other, r.get("PutObject", 0)


def phase_cost(phase, upserts):
    """dollars for the phase as run"""
    other, puts = reqs(phase)
    recv = sum(phase.get("s3BytesReceived", {}).values())
    return other * GET_PER_REQ + puts * PUT_PER_REQ + recv / GB * EGRESS_PER_GB


cells = []
for name, label in [
    ("A-10000000-nodv-u50k", "A local"),
    ("A-10000000-dv-u50k", "A local"),
]:
    cells.append((label, load(res / f"{name}.json")))
order = [
    ("B-10000000-nodv-u50k", "B S3, no cache"),
    ("C-10000000-nodv-u50k", "C S3, natural hits"),
    ("C-10000000-hot50-u50k", "C S3, hot 50%"),
    ("C-10000000-hot90-u50k", "C S3, hot 90%"),
    ("C-10000000-hot95-u50k", "C S3, hot 95%"),
    ("C-10000000-hot99-u50k", "C S3, hot 99%"),
    ("B-10000000-dv-u50k", "B S3, no cache"),
    ("C-10000000-hot90-dv-u50k", "C S3, hot 90%"),
]
for name, label in order:
    p = res / "s3" / f"{name}.json"
    if p.exists():
        cells.append((label, load(p)))

print("### Table 1. 10M keys on S3 (A local), 50k upserts per phase\n")
print(
    "| store | DV ptr | hit rate (random) | bootstrap, max subtask (s) | random upserts/s | clustered upserts/s | "
    "get p50 / p99 / p99.9 (µs), random | checkpoint p50 / max (ms) | rows ok |"
)
print("|---|---|---|---|---|---|---|---|---|")
for label, d in cells:
    r = d["random"]
    hit = f"{r.get('cacheHitRate', 0) * 100:.1f}%" if "C S3" in label else "n/a"
    print(
        f"| {label} | {'yes' if d['dvPointer'] else 'no'} | {hit} | {d['bootstrapMsMaxSubtask'] / 1000:.1f} | "
        f"{n(d['randomPerS'])} | {n(d['clusteredPerS'])} | "
        f"{us(r['getNsP50']):,.1f} / {us(r['getNsP99']):,.1f} / {us(r['getNsP999']):,.1f} | "
        f"{n(d['checkpointMsP50'])} / {n(d['checkpointMsMax'])} | {d['rowsOk']} |"
    )

print("\n### Table 2. Local disk reference (earlier report, 10M keys, 1M upserts per phase, round 1)\n")
print("| store | DV ptr | random upserts/s | clustered upserts/s | get p50 / p99 / p99.9 (µs) |")
print("|---|---|---|---|---|")
for name, label in [
    ("A-10000000-nodv", "A"),
    ("B-10000000-nodv", "B"),
    ("C-10000000-nodv", "C (10% hits)"),
    ("C-10000000-hot99", "C (99% hits)"),
    ("A-10000000-dv", "A"),
    ("B-10000000-dv", "B"),
]:
    p = local / f"{name}.json"
    if not p.exists():
        continue
    d = load(p)
    r = d["random"]
    print(
        f"| {label} | {'yes' if d['dvPointer'] else 'no'} | {n(d['randomPerS'])} | {n(d['clusteredPerS'])} | "
        f"{us(r['getNsP50']):,.1f} / {us(r['getNsP99']):,.1f} / {us(r['getNsP999']):,.1f} |"
    )

print("\n### Table 3. S3 requests and cost\n")
print(
    "GETs and bytes are what the SDK interceptor counted (`BenchS3FileIO`). `HeadObject` is priced as a GET. "
    "Cost per 10M upserts scales one phase's requests per upsert to 10M; it is an extrapolation, "
    "and excludes the bootstrap (a one-time cost, shown separately).\n"
)
print(
    "| store | hit rate | GETs random / clustered (50k each) | GETs per upsert, random | MB received, random | "
    "PUTs random | $ per 10M random upserts | $ per 10M clustered upserts | bootstrap $ (PUTs + GETs) |"
)
print("|---|---|---|---|---|---|---|---|---|")
total = 0.0
for label, d in cells:
    if label == "A local":
        continue
    r, c, b = d["random"], d["clustered"], d["s3BootstrapAndWarm"]
    upd = d["updatesPerPhase"]
    gr = r["s3Requests"].get("GetObject", 0)
    gc = c["s3Requests"].get("GetObject", 0)
    scale = 10_000_000 / upd
    cr = phase_cost(r, upd) * scale
    cc = phase_cost(c, upd) * scale
    bc = phase_cost(b, 0)
    total += phase_cost(r, upd) + phase_cost(c, upd) + bc
    hit = f"{r.get('cacheHitRate', 0) * 100:.1f}%" if "C S3" in label else "0%"
    print(
        f"| {label}{' (DV)' if d['dvPointer'] else ''} | {hit} | {n(gr)} / {n(gc)} | {gr / upd:.3f} | "
        f"{sum(r['s3BytesReceived'].values()) / 1e6:,.1f} | {n(r['s3Requests'].get('PutObject', 0))} | "
        f"{cr:,.2f} | {cc:,.2f} | {bc:,.3f} |"
    )
print(f"\nSum of the S3 cells above, requests and egress as run (excluding savepoints): ${total:,.2f}.\n")

print("### Table 4. GETs saved by the cache, random phase, against B without a cache\n")
base = None
for label, d in cells:
    if label.startswith("B S3") and not d["dvPointer"]:
        base = d["random"]["s3Requests"].get("GetObject", 0)
print("| hit rate | GETs per 50k upserts | saved vs B | saved per extra hit-rate point |")
print("|---|---|---|---|")
prev = None
rows = []
for label, d in cells:
    if "C S3" in label and not d["dvPointer"]:
        r = d["random"]
        rows.append((r.get("cacheHitRate", 0), r["s3Requests"].get("GetObject", 0), label))
rows.sort()
for hit, g, label in rows:
    saved = base - g if base is not None else 0
    step = ""
    if prev is not None and hit > prev[0]:
        step = f"{(prev[1] - g) / ((hit - prev[0]) * 100):,.0f}"
    print(f"| {hit * 100:.1f}% | {n(g)} | {n(saved)} | {step} |")
    prev = (hit, g)

# CDF svg
curves = []
for label, d in cells:
    if label == "A local" or d["dvPointer"]:
        continue
    cdf = d["random"]["getNsCdf"]
    pts = [(us(max(v, 1)), float(q)) for q, v in cdf.items()]
    pts.sort(key=lambda t: t[1])
    tag = label.replace("S3, ", "").replace("S3 ", "")
    curves.append((tag, pts))
width, height = 760, 420
left, right, top, bottom = 70, 170, 30, 50
xs = [p[0] for _, pts in curves for p in pts]
lo, hi = math.floor(math.log10(min(xs))), math.ceil(math.log10(max(xs)))


def X(v):
    return left + (math.log10(v) - lo) / (hi - lo) * (width - left - right)


def Y(q):
    return top + (1 - q) * (height - top - bottom)


colors = ["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728", "#9467bd", "#8c564b", "#e377c2"]
svg = [
    f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" font-family="sans-serif" font-size="11">',
    f'<rect width="{width}" height="{height}" fill="white"/>',
    f'<text x="{(left + width - right) / 2}" y="16" text-anchor="middle" font-size="13">Lookup latency CDF on S3, random phase, 10M keys (laptop to eu-west-3)</text>',
]
for e in range(lo, hi + 1):
    x = X(10**e)
    svg.append(f'<line x1="{x:.1f}" y1="{top}" x2="{x:.1f}" y2="{height - bottom}" stroke="#ddd"/>')
    svg.append(f'<text x="{x:.1f}" y="{height - bottom + 16}" text-anchor="middle">{10**e:g} µs</text>')
for q in (0.0, 0.25, 0.5, 0.75, 0.9, 0.99, 1.0):
    y = Y(q)
    svg.append(f'<line x1="{left}" y1="{y:.1f}" x2="{width - right}" y2="{y:.1f}" stroke="#ddd"/>')
    svg.append(f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{q:g}</text>')
svg.append(f'<text x="{(left + width - right) / 2}" y="{height - 8}" text-anchor="middle">get latency (log scale)</text>')
svg.append(f'<text x="14" y="{(top + height - bottom) / 2}" transform="rotate(-90 14 {(top + height - bottom) / 2})" text-anchor="middle">fraction of lookups at or below</text>')
for i, (tag, pts) in enumerate(curves):
    col = colors[i % len(colors)]
    path = " ".join(f"{'M' if j == 0 else 'L'}{X(v):.1f},{Y(q):.1f}" for j, (v, q) in enumerate(pts))
    svg.append(f'<path d="{path}" fill="none" stroke="{col}" stroke-width="2"/>')
    ly = top + 14 + i * 18
    svg.append(f'<line x1="{width - right + 10}" y1="{ly}" x2="{width - right + 30}" y2="{ly}" stroke="{col}" stroke-width="2"/>')
    svg.append(f'<text x="{width - right + 36}" y="{ly + 4}">{tag}</text>')
svg.append("</svg>")
print("\n### Figure 1. Lookup latency CDF by cache hit rate (S3, random phase)\n")
print("\n".join(svg))
