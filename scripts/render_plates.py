#!/usr/bin/env python3
"""Deterministic engineering-plate SVG renderer for ledger-double-entry.

Reads benchmarks/sqlite-100k-sigkill.json, benchmarks/postgres-100k-sigkill.json,
and assets/FONTS.md, validates v0.2 benchmark reconciliation and provenance, and renders
both assets/ledger-double-entry-plate.svg and assets/ledger-double-entry-plate-dark.svg.

Standard render and --check modes use Python 3 standard library modules only.
The one-time --rename-plex-woff2 migration flag requires fontTools and brotli.
"""

from __future__ import annotations

import argparse
import base64
import difflib
import hashlib
import io
import json
import math
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from xml.sax.saxutils import escape

REPO_ROOT = Path(__file__).resolve().parent.parent
SQLITE_BENCH = REPO_ROOT / "benchmarks" / "sqlite-100k-sigkill.json"
POSTGRES_BENCH = REPO_ROOT / "benchmarks" / "postgres-100k-sigkill.json"
FONTS_MD = REPO_ROOT / "assets" / "FONTS.md"
LIGHT_SVG = REPO_ROOT / "assets" / "ledger-double-entry-plate.svg"
DARK_SVG = REPO_ROOT / "assets" / "ledger-double-entry-plate-dark.svg"

FONT_FACE_RE = re.compile(
    r'^@font-face\{font-family:"([^"]+)";font-weight:(\d+);font-style:([^;]+);'
    r'src:url\("data:font/woff2;base64,([A-Za-z0-9+/=]+)"\) format\("woff2"\);\}$'
)
URL_RE = re.compile(r'https?://[^\s"\'<>)]+')
HEX40_RE = re.compile(r'^[0-9a-f]{40}$')


def _ceil_rank(n: int, pct: int) -> int:
    return (n * pct + 99) // 100


def validate_benchmark(path: Path, expected_driver: str) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("driver") != expected_driver:
        raise ValueError(f"{path}: expected driver={expected_driver!r}, got {data.get('driver')!r}")
    if data.get("verified") is not True:
        raise ValueError(f"{path}: verified must be true")
    total_ops = int(data["total_operations"])
    if total_ops <= 0:
        raise ValueError(f"{path}: total_operations must be positive")
    for zero_field in (
        "overdrafts_leaked",
        "duplicate_postings",
        "broken_hashes",
        "leaked_pending_minor",
        "conservation_drift_minor",
        "outbox_gaps",
    ):
        if int(data.get(zero_field, -1)) != 0:
            raise ValueError(f"{path}: {zero_field} must be 0, got {data.get(zero_field)!r}")

    seed_entries = int(data.get("seed_entries", 0))
    fx_posted = int(data.get("fx_conversions_posted", 0))
    batches_posted = int(data.get("batches_posted", 0))
    batch_entries = int(data.get("batch_entries_posted", 0))
    outbox_verified = int(data.get("outbox_events_verified", 0))
    merkle_verified = int(data.get("merkle_proofs_verified", 0))
    if seed_entries < 2:
        raise ValueError(f"{path}: seed_entries must be >= 2 for v0.2 mix, got {seed_entries}")
    if fx_posted <= 0:
        raise ValueError(f"{path}: fx_conversions_posted must be > 0, got {fx_posted}")
    if batches_posted <= 0 or batch_entries <= 0:
        raise ValueError(f"{path}: batches_posted and batch_entries_posted must be > 0")
    if outbox_verified <= 0:
        raise ValueError(f"{path}: outbox_events_verified must be > 0, got {outbox_verified}")
    if merkle_verified != 3:
        raise ValueError(f"{path}: merkle_proofs_verified must equal 3, got {merkle_verified}")

    prov = data.get("provenance") or {}
    sha = str(prov.get("code_git_sha", ""))
    if not HEX40_RE.match(sha):
        raise ValueError(f"{path}: provenance.code_git_sha invalid: {sha!r}")
    if prov.get("git_dirty") is not False:
        raise ValueError(f"{path}: provenance.git_dirty must be false")
    for req_key in ("go_version", "goos", "goarch", "driver_module", "engine_version", "recorded_at_utc"):
        if not str(prov.get(req_key, "")).strip():
            raise ValueError(f"{path}: provenance.{req_key} must be non-empty")

    windows = data.get("windows") or []
    if len(windows) != 20:
        raise ValueError(f"{path}: expected 20 windows, got {len(windows)}")

    sum_ops = 0
    sum_kills = 0
    sum_replays = 0
    sum_lt = 0
    sum_le = 0
    weighted_sum = 0
    for idx, w in enumerate(windows, 1):
        if int(w["window"]) != idx:
            raise ValueError(f"{path}: window index mismatch at {idx}")
        op_count = int(w["op_count"])
        if op_count <= 0:
            raise ValueError(f"{path}: window {idx} op_count must be positive")
        sum_ops += op_count
        if int(w["completed_ops"]) != sum_ops:
            raise ValueError(f"{path}: window {idx} completed_ops mismatch")
        ladder = [
            int(w["min_latency_us"]),
            int(w["p25_latency_us"]),
            int(w["p50_latency_us"]),
            int(w["p75_latency_us"]),
            int(w["p95_latency_us"]),
            int(w["p99_latency_us"]),
            int(w["max_latency_us"]),
        ]
        if ladder[0] <= 0 or any(ladder[i] > ladder[i + 1] for i in range(len(ladder) - 1)):
            raise ValueError(f"{path}: window {idx} latency ladder non-monotonic: {ladder}")
        sum_kills += int(w["sigkills_in_window"])
        sum_replays += int(w["replays_in_window"])
        sum_lt += int(w["count_lt_headline_p50"])
        sum_le += int(w["count_le_headline_p50"])
        weighted_sum += int(w["mean_latency_us"]) * op_count

    if sum_ops != total_ops:
        raise ValueError(f"{path}: sum(op_count)={sum_ops} != total_operations={total_ops}")
    if sum_kills != int(data["sigkill_cycles"]):
        raise ValueError(f"{path}: sum(sigkills_in_window)={sum_kills} != sigkill_cycles")
    if sum_replays != int(data["idempotent_replays"]):
        raise ValueError(f"{path}: sum(replays_in_window)={sum_replays} != idempotent_replays")
    if int(data["scheduled_replays"]) + int(data["crash_recovery_replays"]) != int(data["idempotent_replays"]):
        raise ValueError(f"{path}: scheduled + crash_recovery != idempotent_replays")

    want_head_seq = (
        seed_entries
        + int(data["transfers_posted"])
        + int(data["partial_captures"])
        + int(data["holds_voided"])
        + int(data["expired_holds_swept"])
        + 2 * fx_posted
        + batch_entries
    )
    if int(data["head_seq"]) != want_head_seq:
        raise ValueError(f"{path}: head_seq={data['head_seq']} != expected {want_head_seq}")

    rank50 = _ceil_rank(total_ops, 50)
    if not (sum_lt < rank50 <= sum_le):
        raise ValueError(f"{path}: pooled median rank50={rank50} failed (lt={sum_lt}, le={sum_le})")

    weighted_mean = (weighted_sum + total_ops // 2) // total_ops
    if abs(weighted_mean - int(data["mean_latency_us"])) > 1:
        raise ValueError(f"{path}: weighted mean {weighted_mean} diverges from mean_latency_us {data['mean_latency_us']}")

    return data


def read_ofl_text_from_fonts_md() -> str:
    raw = FONTS_MD.read_text(encoding="utf-8")
    m = re.search(r"```text\n(.*?)\n```", raw, flags=re.DOTALL)
    if not m:
        raise ValueError(f"{FONTS_MD}: could not locate SIL OFL text block")
    text = m.group(1)
    if URL_RE.search(text):
        raise ValueError(f"{FONTS_MD}: OFL license block unexpectedly contains an external URL")
    return text


def extract_font_faces(svg_path: Path) -> list[tuple[str, str, str, str]]:
    faces: list[tuple[str, str, str, str]] = []
    for line in svg_path.read_text(encoding="utf-8").splitlines():
        m = FONT_FACE_RE.match(line.strip())
        if m:
            faces.append((m.group(1), m.group(2), m.group(3), m.group(4)))
    if len(faces) != 7:
        raise ValueError(f"{svg_path}: expected 7 @font-face rules, found {len(faces)}")
    return faces


def rename_plex_woff2(b64_data: str) -> str:
    from fontTools.ttLib import TTFont  # Lazy import: used only for one-time --rename-plex-woff2

    raw = base64.b64decode(b64_data)
    tt = TTFont(io.BytesIO(raw))
    name_tbl = tt["name"]
    for rec in name_tbl.names:
        try:
            txt = rec.toUnicode()
        except Exception:
            continue
        if rec.nameID == 0:
            new_txt = 'Copyright © 2017 IBM Corp. with Reserved Font Name "Plex".'
        elif rec.nameID in (1, 3, 4, 6, 16):
            new_txt = (
                txt.replace("IBM Plex Mono", "LDE Mono")
                .replace("IBMPlexMono", "LDEMono")
                .replace(";IBM ;", ";LDE ;")
            )
        else:
            continue
        name_tbl.setName(new_txt, rec.nameID, rec.platformID, rec.platEncID, rec.langID)

    out = io.BytesIO()
    tt.flavor = "woff2"
    tt.save(out)
    return base64.b64encode(out.getvalue()).decode("ascii")


def choose_y_axis_step(peak_ops: int) -> tuple[int, int]:
    """Select clean 5-interval Y-axis step guaranteeing >= 10% headroom above peak_ops."""
    min_ymax = peak_ops / 0.90
    min_step = min_ymax / 5.0
    if min_step <= 0:
        return 100, 500
    exp = math.floor(math.log10(min_step))
    base = 10 ** exp
    for mult in (1.0, 1.2, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 12.0, 15.0):
        step = int(round(mult * base))
        if step > 0 and 5 * step >= min_ymax:
            return step, 5 * step
    step = int(math.ceil(min_step / 100.0)) * 100
    return step, 5 * step


def short_pg_version(engine_version: str) -> str:
    return engine_version.strip().split()[0]


def short_hash_tip(head_hash: str) -> str:
    h = head_hash.strip().upper()
    return f"{h[:10]}..{h[-4:]}"


def fmt_seconds_2dp(elapsed_ms: int) -> str:
    hundredths = (elapsed_ms + 5) // 10
    return f"{hundredths // 100}.{hundredths % 100:02d} s"


def render_svg(
    theme: str,
    sq: dict,
    pg: dict,
    font_faces: list[tuple[str, str, str, str]],
    ofl_text: str,
) -> str:
    if theme == "light":
        pal = {
            "bg": "#EDEBE6",
            "card_bg": "#F4F2EE",
            "mid_bg": "rgba(31,63,168,0.12)",
            "footer_bg": "#F3F1EC",
            "ink": "#1B1B22",
            "ink_sub": "#3D3D47",
            "muted": "#5E5E68",
            "primary": "#1F3FA8",
            "accent": "#D8432A",
            "rule": "rgba(27,27,34,0.24)",
            "rule_soft": "rgba(27,27,34,0.11)",
            "grid": "rgba(27,27,34,0.045)",
            "bar_fill": "rgba(31,63,168,0.20)",
            "bar_word": "cobalt",
        }
    elif theme == "dark":
        pal = {
            "bg": "#0A1834",
            "card_bg": "#10224A",
            "mid_bg": "rgba(62,108,224,0.26)",
            "footer_bg": "#0D1E40",
            "ink": "#E9E6DD",
            "ink_sub": "#C4C7D1",
            "muted": "#99A2B7",
            "primary": "#7BA4FF",
            "accent": "#EE5C40",
            "rule": "rgba(233,230,221,0.26)",
            "rule_soft": "rgba(233,230,221,0.12)",
            "grid": "rgba(233,230,221,0.048)",
            "bar_fill": "rgba(123,164,255,0.25)",
            "bar_word": "cyanotype",
        }
    else:
        raise ValueError(f"unknown theme: {theme}")

    sq_ops = int(sq["throughput_ops_per_sec"])
    pg_ops = int(pg["throughput_ops_per_sec"])
    sq_kills = int(sq["sigkill_cycles"])
    pg_kills = int(pg["sigkill_cycles"])
    total_kills = sq_kills + pg_kills
    pg_ver = short_pg_version(str(pg["provenance"]["engine_version"]))

    sq_win_ops = [int(w["ops_per_sec"]) for w in sq["windows"]]
    pg_win_ops = [int(w["ops_per_sec"]) for w in pg["windows"]]
    peak_ops = max(max(sq_win_ops), max(pg_win_ops))
    y_step, y_max = choose_y_axis_step(peak_ops)

    sq_min, sq_max = min(sq_win_ops), max(sq_win_ops)
    pg_max = max(pg_win_ops)
    sq_p50_ms = int(sq["p50_latency_us"]) / 1000.0
    sq_p95_ms = int(sq["p95_latency_us"]) / 1000.0
    pg_p50_ms = int(pg["p50_latency_us"]) / 1000.0
    pg_p95_ms = int(pg["p95_latency_us"]) / 1000.0
    sq_sec_str = fmt_seconds_2dp(int(sq["elapsed_ms"]))
    pg_sec_str = fmt_seconds_2dp(int(pg["elapsed_ms"]))
    sq_rec_med = int(sq["recovery_median_ms"])
    pg_rec_med = int(pg["recovery_median_ms"])

    metadata_body = "\n".join(
        [
            "Embedded Font Notices (SIL Open Font License 1.1; see assets/FONTS.md):",
            "- Instrument Serif (400 normal, 400 italic): Copyright 2022 The Instrument Serif Project Authors (github.com/Instrument/instrument-serif)",
            "- Inter Tight (400, 500, 600 normal): Copyright 2022 The Inter Project Authors (github.com/rsms/inter-tight)",
            '- LDE Mono (400, 500 normal; subsetted Modified Version derived from IBM Plex Mono, renamed per SIL OFL 1.1 Clause 3): Copyright © 2017 IBM Corp. with Reserved Font Name "Plex".',
            "",
            ofl_text,
        ]
    )

    lines: list[str] = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1280 860" width="1280" height="860" role="img" aria-labelledby="lde-title lde-desc">',
        '<title id="lde-title">ledger-double-entry v0.2 — Write-Path Invariants and Two 100,000-Op SIGKILL Chaos Runs</title>',
        (
            f'<desc id="lde-desc">Engineering plate DWG LDE-01 REV E showing two 100,000-op v0.2 runs ({total_kills} SIGKILLs total): '
            f'SQLite WAL ({sq_ops:,} ops/s, {sq_kills} SIGKILLs) and PostgreSQL {escape(pg_ver)} ({pg_ops:,} ops/s, {pg_kills} SIGKILLs) '
            'with FX clearing/rounding, atomic batches, Level-4 hash-chained outbox (0 gaps), 3 anchored RFC 9162 Merkle proofs, '
            '0 overdrafts, 0 duplicate postings, 0 broken hashes, and 0-cent conservation drift.</desc>'
        ),
        f"<metadata>\n{escape(metadata_body)}\n</metadata>",
        "<defs><style><![CDATA[",
    ]

    for fam, weight, style, b64 in font_faces:
        lines.append(
            f'@font-face{{font-family:"{fam}";font-weight:{weight};font-style:{style};'
            f'src:url("data:font/woff2;base64,{b64}") format("woff2");}}'
        )

    lines.extend(
        [
            f'.serif {{ font-family: "Instrument Serif", Georgia, serif; fill: {pal["ink"]}; }}',
            f'.serif-i {{ font-family: "Instrument Serif", Georgia, serif; font-style: italic; fill: {pal["ink_sub"]}; }}',
            f'.sans {{ font-family: "Inter Tight", -apple-system, sans-serif; fill: {pal["ink"]}; }}',
            f'.sans-b {{ font-family: "Inter Tight", -apple-system, sans-serif; font-weight: 600; fill: {pal["ink"]}; }}',
            f'.mono {{ font-family: "LDE Mono", monospace; font-variant-numeric: tabular-nums; fill: {pal["ink_sub"]}; }}',
            f'.mono-b {{ font-family: "LDE Mono", monospace; font-weight: 500; font-variant-numeric: tabular-nums; fill: {pal["ink"]}; }}',
            f'.cap {{ font-family: "LDE Mono", monospace; font-size: 10.5px; letter-spacing: 0.08em; font-variant-numeric: tabular-nums; fill: {pal["muted"]}; }}',
            "]]></style>",
            f'<pattern id="bp-grid" width="24" height="24" patternUnits="userSpaceOnUse"><path d="M 24 0 L 0 0 0 24" fill="none" stroke="{pal["grid"]}" stroke-width="1"/></pattern>',
            f'<marker id="arr-cy" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 7 4 L 0 7 z" fill="{pal["primary"]}"/></marker>',
            "</defs>",
            f'<rect x="0" y="0" width="1280" height="860" fill="{pal["bg"]}"/>',
            '<rect x="23" y="23" width="1234" height="814" fill="url(#bp-grid)"/>',
            f'<rect x="18" y="18" width="1244" height="824" fill="none" stroke="{pal["ink"]}" stroke-width="1.25"/>',
            f'<rect x="23" y="23" width="1234" height="814" fill="none" stroke="{pal["rule_soft"]}" stroke-width="1"/>',
            '<text x="42" y="52" class="serif" font-size="25">ledger-double-entry</text>',
            '<text x="256" y="51" class="serif-i" font-size="17">v0.2 · FX, Batches, Schedules, RFC 9162 Merkle Proofs &amp; Level-4 Outbox</text>',
            '<text x="1238" y="50" class="cap" text-anchor="end">GO 1.24 · ZERO CGO · SQLITE WAL + PGX/V5 (TESTED PG 14–17) · MIT</text>',
            f'<line x1="36" y1="68" x2="1244" y2="68" stroke="{pal["rule"]}" stroke-width="1"/>',
            '<text x="42" y="92" class="cap">01 · v0.2 WRITE-PATH INVARIANT PIPELINE — LOOPBACK GUARD · 4-LEVEL COLLATE "C" LOCKS · MERKLE &amp; OUTBOX</text>',
            f'<rect x="42" y="106" width="344" height="148" rx="2" fill="{pal["card_bg"]}" stroke="{pal["rule"]}" stroke-width="1"/>',
            f'<text x="58" y="126" class="cap" fill="{pal["accent"]}">HTTP / METRICS GATE (127.0.0.1 LOOPBACK)</text>',
            '<text x="58" y="147" class="sans-b" font-size="14">Host/CSRF Guard &amp; Bounded Metrics</text>',
            f'<line x1="58" y1="157" x2="370" y2="157" stroke="{pal["rule_soft"]}" stroke-width="1"/>',
            '<text x="58" y="177" class="mono" font-size="11">Unauth loopback · Host/Origin CSRF 403</text>',
            '<text x="58" y="196" class="mono" font-size="11">8 Idem-Key routes · OpenAPI 1.1 parity</text>',
            '<text x="58" y="215" class="mono" font-size="11">Closed-enum /metrics &amp; /v1/metrics JSON</text>',
            '<text x="58" y="234" class="mono" font-size="11">UseNumber() int64 · reserved key guard</text>',
            f'<line x1="392" y1="180" x2="456" y2="180" stroke="{pal["primary"]}" stroke-width="1.6" marker-end="url(#arr-cy)"/>',
            f'<text x="424" y="168" class="mono-b" font-size="9.5" text-anchor="middle" fill="{pal["primary"]}">Byte Sort</text>',
            f'<text x="424" y="197" class="mono" font-size="9.5" text-anchor="middle" fill="{pal["muted"]}">COLLATE "C"</text>',
            f'<rect x="462" y="106" width="372" height="148" rx="2" fill="{pal["mid_bg"]}" stroke="{pal["primary"]}" stroke-width="1.35"/>',
            f'<text x="478" y="126" class="cap" fill="{pal["primary"]}">4-LEVEL ATOMIC ACCOUNTING ENGINE</text>',
            '<text x="478" y="147" class="sans-b" font-size="14">FX, Batches, Schedules &amp; Holds</text>',
            f'<line x1="478" y1="157" x2="818" y2="157" stroke="{pal["rule_soft"]}" stroke-width="1"/>',
            '<text x="478" y="177" class="mono" font-size="11">L1 accts -&gt; L2 holds/sched -&gt; L3/L4 heads</text>',
            '<text x="478" y="196" class="mono" font-size="11">big.Int rational FX + clearing/rounding</text>',
            '<text x="478" y="215" class="mono" font-size="11">1..100 atomic batches + effective dates</text>',
            '<text x="478" y="234" class="mono" font-size="11">Gap-free Level-4 hash-chained outbox</text>',
            f'<line x1="840" y1="180" x2="904" y2="180" stroke="{pal["primary"]}" stroke-width="1.6" marker-end="url(#arr-cy)"/>',
            f'<text x="872" y="168" class="mono-b" font-size="9.5" text-anchor="middle" fill="{pal["primary"]}">Immutable</text>',
            f'<text x="872" y="197" class="mono" font-size="9.5" text-anchor="middle" fill="{pal["muted"]}">0 Mutate</text>',
            f'<rect x="910" y="106" width="328" height="148" rx="2" fill="{pal["card_bg"]}" stroke="{pal["rule"]}" stroke-width="1"/>',
            '<text x="926" y="126" class="cap">AUDITOR &amp; RFC 9162 MERKLE PROOFS</text>',
            '<text x="926" y="147" class="sans-b" font-size="14">SQLite WAL &amp; PostgreSQL (14–17)</text>',
            f'<line x1="926" y1="157" x2="1222" y2="157" stroke="{pal["rule_soft"]}" stroke-width="1"/>',
            '<text x="926" y="177" class="mono" font-size="11">UPDATE/DELETE/TRUNCATE -&gt; ABORT / 23000</text>',
            '<text x="926" y="196" class="mono" font-size="11">Hash-bound FX + eff-date + outbox audit</text>',
            '<text x="926" y="215" class="mono" font-size="11">MVCC point-in-time trial balances</text>',
            '<text x="926" y="234" class="mono" font-size="11">Offline anchored Merkle verify (exit 3)</text>',
            f'<line x1="36" y1="272" x2="1244" y2="272" stroke="{pal["rule"]}" stroke-width="1"/>',
            f'<text x="42" y="296" class="cap">02 · HERO CHART — TWO 100,000-OP v0.2 SIGKILL CHAOS RUNS (SQLITE WAL {sq_kills} KILLS &amp; PG {escape(pg_ver)} {pg_kills} KILLS)</text>',
            (
                f'<text x="42" y="315" class="sans" font-size="12.5" fill="{pal["ink_sub"]}">'
                f'Axis starts at 0 ops/s · 20 × 5,000-op windows per run (32 workers, 64 wallets, v0.2 mix) · '
                f'{pal["bar_word"]} bars = SQLite WAL · dashed ink trace = PostgreSQL {escape(pg_ver)}</text>'
            ),
        ]
    )

    for tick_idx in range(6):
        val = tick_idx * y_step
        y_pos = 708.0 - tick_idx * 72.0
        stroke = pal["rule"] if tick_idx == 0 else pal["rule_soft"]
        lines.append(f'<line x1="98.0" y1="{y_pos:.1f}" x2="918.0" y2="{y_pos:.1f}" stroke="{stroke}" stroke-width="1"/>')
        lines.append(f'<text x="88.0" y="{y_pos + 3.5:.1f}" class="mono" font-size="10.5" text-anchor="end">{val:,}</text>')

    sq_pts: list[str] = []
    pg_pts: list[str] = []
    for i, w in enumerate(sq["windows"]):
        ops = int(w["ops_per_sec"])
        x = 103.0 + i * 41.0
        cx = 118.5 + i * 41.0
        bar_y = 708.0 - (ops / y_max) * 360.0
        bar_h = 708.0 - bar_y
        killed = int(w["sigkills_in_window"]) > 0
        stroke = pal["accent"] if killed else pal["primary"]
        lines.append(
            f'<rect x="{x:.1f}" y="{bar_y:.1f}" width="31.0" height="{bar_h:.1f}" '
            f'fill="{pal["bar_fill"]}" stroke="{stroke}" stroke-width="1"/>'
        )
        if killed:
            lines.append(f'<circle cx="{cx:.1f}" cy="354.0" r="2.8" fill="{pal["accent"]}"/>')
        sq_pts.append(f"{cx:.1f},{bar_y:.1f}")

        pg_w_ops = int(pg["windows"][i]["ops_per_sec"])
        pg_y = 708.0 - (pg_w_ops / y_max) * 360.0
        pg_pts.append(f"{cx:.1f},{pg_y:.1f}")

    lines.append(f'<polyline points="{" ".join(sq_pts)}" fill="none" stroke="{pal["primary"]}" stroke-width="1.85"/>')
    lines.append(
        f'<polyline points="{" ".join(pg_pts)}" fill="none" stroke="{pal["ink"]}" stroke-width="1.6" stroke-dasharray="5,3"/>'
    )
    lines.append(
        f'<text x="106.0" y="341.0" class="mono-b" font-size="10" fill="{pal["accent"]}">'
        f'SQLite WAL: {sq_ops:,} ops/s ({sq_kills} SIGKILLs, {sq_rec_med} ms med) · '
        f'PostgreSQL {escape(pg_ver)}: {pg_ops:,} ops/s ({pg_kills} SIGKILLs, {pg_rec_med} ms med)</text>'
    )

    for tx, lbl, anchor in (
        (98.0, "0", "start"),
        (303.0, "25,000", "middle"),
        (508.0, "50,000", "middle"),
        (713.0, "75,000", "middle"),
        (918.0, "100,000 ops", "end"),
    ):
        lines.append(f'<line x1="{tx:.1f}" y1="708.0" x2="{tx:.1f}" y2="713.0" stroke="{pal["rule"]}" stroke-width="1"/>')
        lines.append(f'<text x="{tx:.1f}" y="727.0" class="mono" font-size="10" text-anchor="{anchor}">{lbl}</text>')

    lines.extend(
        [
            (
                f'<text x="508.0" y="748" class="mono" font-size="10" text-anchor="middle" fill="{pal["muted"]}">'
                f'SQLite window range: {sq_min:,}–{sq_max:,} ops/s (p50 {sq_p50_ms:.1f} ms / p95 {sq_p95_ms:.1f} ms) · '
                f'PostgreSQL {escape(pg_ver)} peak: {pg_max:,} ops/s (p50 {pg_p50_ms:.1f} ms / p95 {pg_p95_ms:.1f} ms)</text>'
            ),
            (
                f'<text x="508.0" y="766" class="mono" font-size="10" text-anchor="middle" fill="{pal["muted"]}">'
                f'Recorded-run mid-SIGKILL replays (varies with kill timing): {int(sq["crash_recovery_replays"]):,} on SQLite ({int(sq["idempotent_replays"]):,} total) · '
                f'{int(pg["crash_recovery_replays"]):,} on PostgreSQL ({int(pg["idempotent_replays"]):,} total)</text>'
            ),
            f'<rect x="944" y="340" width="294" height="432" rx="2" fill="{pal["card_bg"]}" stroke="{pal["rule"]}" stroke-width="1"/>',
            f'<text x="960" y="365" class="serif-i" font-size="17" fill="{pal["ink"]}">"Two 100,000-op v0.2 runs ({total_kills} kills):</text>',
            f'<text x="960" y="386" class="serif-i" font-size="17" fill="{pal["ink"]}">zero drift across USD+EUR FX, batches,</text>',
            f'<text x="960" y="407" class="serif-i" font-size="17" fill="{pal["ink"]}">outbox chain &amp; RFC 9162 Merkle proofs."</text>',
            f'<line x1="960" y1="420" x2="1222" y2="420" stroke="{pal["rule_soft"]}" stroke-width="1"/>',
        ]
    )

    kpis = [
        ("SQLite 100k sust.", f"{sq_ops:,} ops/s ({sq_sec_str})", pal["ink"]),
        (f"PG {pg_ver} 100k sust.", f"{pg_ops:,} ops/s ({pg_sec_str})", pal["ink"]),
        ("SIGKILLs (SQ / PG)", f"{sq_kills} ({sq_rec_med} ms) / {pg_kills} ({pg_rec_med} ms)", pal["ink"]),
        ("Journal head seq", f'{int(sq["head_seq"]):,} / {int(pg["head_seq"]):,}', pal["ink"]),
        (
            "FX / Batches (ea.)",
            f'{int(sq["fx_conversions_posted"]):,} / {int(sq["batches_posted"]):,} (4k+4k seq)',
            pal["ink"],
        ),
        (
            "Outbox verified",
            f'{int(sq["outbox_events_verified"]):,} / {int(pg["outbox_events_verified"]):,}',
            pal["ink"],
        ),
        ("Outbox gaps", "0 (SQ) · 0 (PG)", pal["primary"]),
        ("Merkle proofs", f'{int(sq["merkle_proofs_verified"])}/3 (SQ) · {int(pg["merkle_proofs_verified"])}/3 (PG)', pal["primary"]),
        (
            "Overdrafts blocked",
            f'{int(sq["overdraft_rejections"]):,} / {int(pg["overdraft_rejections"]):,} (422)',
            pal["ink"],
        ),
        ("Overdrafts leaked", "0 (SQ) · 0 (PG)", pal["primary"]),
        ("Duplicate postings", "0 (SQ) · 0 (PG)", pal["primary"]),
        ("Broken SHA-256 links", "0 (SQ) · 0 (PG)", pal["primary"]),
        ("Leaked pending minor", "0 c · 0 c", pal["primary"]),
        ("Conservation drift", "0 c · 0 c ($0.00)", pal["primary"]),
    ]

    for idx, (label, value, color) in enumerate(kpis):
        y_row = 441 + idx * 23
        lines.append(f'<text x="960" y="{y_row}" class="mono" font-size="10.2" fill="{pal["muted"]}">{escape(label)}</text>')
        lines.append(
            f'<text x="1222" y="{y_row}" class="mono-b" font-size="10.2" text-anchor="end" fill="{color}">{escape(value)}</text>'
        )

    sq_tip = short_hash_tip(str(sq["head_hash"]))
    pg_tip = short_hash_tip(str(pg["head_hash"]))
    lines.extend(
        [
            f'<line x1="23" y1="790" x2="1257" y2="790" stroke="{pal["ink"]}" stroke-width="1"/>',
            f'<rect x="24" y="791" width="1232" height="45" fill="{pal["footer_bg"]}"/>',
            f'<text x="42" y="809" class="mono-b" font-size="10.5" letter-spacing="0.055em">DWG LDE-01 · REV E · SCALE NTS · DRAWN P.E.B. · LEDGER-DOUBLE-ENTRY v0.2 — TWO 100,000-OP SIGKILL RUNS ({total_kills} SIGKILLS TOTAL)</text>',
            f'<text x="42" y="827" class="mono" font-size="9.5" letter-spacing="0.05em" fill="{pal["muted"]}">ARTIFACTS: BENCHMARKS/{{SQLITE,POSTGRES}}-100K-SIGKILL.JSON · SQ TIP {sq_tip} · PG TIP {pg_tip} · FONTS: SIL OFL 1.1</text>',
            "</svg>",
        ]
    )
    return "\n".join(lines) + "\n"


def validate_generated_svg(svg_text: str, label: str) -> None:
    ET.fromstring(svg_text.encode("utf-8"))
    if "<!--" in svg_text:
        raise ValueError(f"{label}: XML comments are disallowed; use <metadata> for notices")
    m = re.search(r"<style>(.*?)</style>", svg_text, flags=re.DOTALL)
    if not m:
        raise ValueError(f"{label}: missing <style> section")
    style_body = m.group(1)
    if "IBM Plex Mono" in style_body:
        raise ValueError(f"{label}: embedded @font-face/CSS must use LDE Mono, not IBM Plex Mono")
    if '"LDE Mono"' not in style_body:
        raise ValueError(f"{label}: embedded @font-face/CSS must reference LDE Mono")
    urls = URL_RE.findall(svg_text)
    bad = [u for u in urls if u != "http://www.w3.org/2000/svg"]
    if bad:
        raise ValueError(f"{label}: disallowed external URLs found: {bad}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Render or verify ledger-double-entry engineering SVG plates.")
    parser.add_argument("--check", action="store_true", help="Exit non-zero if committed SVGs differ from rendered output.")
    parser.add_argument(
        "--rename-plex-woff2",
        action="store_true",
        help="One-time migration: rename embedded IBM Plex Mono WOFF2 subsets to LDE Mono (requires fontTools + brotli).",
    )
    args = parser.parse_args()

    sq = validate_benchmark(SQLITE_BENCH, "sqlite")
    pg = validate_benchmark(POSTGRES_BENCH, "postgres")
    ofl_text = read_ofl_text_from_fonts_md()

    faces = extract_font_faces(LIGHT_SVG)
    if args.rename_plex_woff2:
        updated_faces: list[tuple[str, str, str, str]] = []
        for fam, weight, style, b64 in faces:
            if fam in ("IBM Plex Mono", "LDE Mono"):
                updated_faces.append(("LDE Mono", weight, style, rename_plex_woff2(b64)))
            else:
                updated_faces.append((fam, weight, style, b64))
        faces = updated_faces
    else:
        expected_fams = [
            ("Instrument Serif", "400", "normal"),
            ("Instrument Serif", "400", "italic"),
            ("Inter Tight", "400", "normal"),
            ("Inter Tight", "500", "normal"),
            ("Inter Tight", "600", "normal"),
            ("LDE Mono", "400", "normal"),
            ("LDE Mono", "500", "normal"),
        ]
        got_fams = [(f, w, s) for f, w, s, _ in faces]
        if got_fams != expected_fams:
            raise ValueError(f"unexpected @font-face families in {LIGHT_SVG}: got {got_fams}, expected {expected_fams}")

    dark_faces = extract_font_faces(DARK_SVG)
    if args.check:
        light_hashes = [hashlib.sha256(b.encode("ascii")).hexdigest() for _, _, _, b in faces]
        dark_hashes = [hashlib.sha256(b.encode("ascii")).hexdigest() for _, _, _, b in dark_faces]
        if light_hashes != dark_hashes:
            raise ValueError("embedded WOFF2 hashes differ between light and dark SVG plates")

    rendered_light = render_svg("light", sq, pg, faces, ofl_text)
    rendered_dark = render_svg("dark", sq, pg, faces, ofl_text)
    validate_generated_svg(rendered_light, str(LIGHT_SVG))
    validate_generated_svg(rendered_dark, str(DARK_SVG))

    if args.check:
        ok = True
        for path, expected in ((LIGHT_SVG, rendered_light), (DARK_SVG, rendered_dark)):
            current = path.read_text(encoding="utf-8")
            if current != expected:
                ok = False
                diff = list(
                    difflib.unified_diff(
                        current.splitlines(),
                        expected.splitlines(),
                        fromfile=str(path),
                        tofile=f"{path} (generated)",
                        lineterm="",
                        n=2,
                    )
                )
                print(f"MISMATCH: {path} ({len(diff)} diff lines)", file=sys.stderr)
                for dline in diff[:40]:
                    if "data:font/woff2;base64," in dline:
                        print("<base64 font line differs>", file=sys.stderr)
                    else:
                        print(dline, file=sys.stderr)
        if not ok:
            return 1
        print("OK: both SVG plates match benchmarks/*.json and assets/FONTS.md byte-for-byte.")
        return 0

    LIGHT_SVG.write_text(rendered_light, encoding="utf-8")
    DARK_SVG.write_text(rendered_dark, encoding="utf-8")
    print(f"Rendered {LIGHT_SVG.relative_to(REPO_ROOT)} and {DARK_SVG.relative_to(REPO_ROOT)} successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
