#!/usr/bin/env python3
"""Read-only sleeve parity for the factor-panel migration.

Two comparisons, both without writing ``sleeve_shadow`` or
``model_predictions``:

* **quality_lowrisk_v1**: the same PIT ``csi1000`` cross-section, scored from
  ``fm1`` and ``fm2``. Reports top-20 / ranked-60 overlap and per-rebalance
  turnover. Differences are expected on express-boundary dates because fm1's
  backfill omitted ``earnings_express.ann_date`` while fm2 is express-aware.
* **dividend_lowturn_v1**: the same daily-basic data, once restricted to the
  old ``stock_scores.index_codes=hs300`` label and once to PIT hs300 members.
  This isolates the universe-source change; the sleeve does not read the panel.

Usage::

    python tools/sleeve_parity.py --start 20240101 --end 20251231
    python tools/sleeve_parity.py --sleeve quality --start 20240101 --end 20241231
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pandas as pd

from portfolio.db import get_app_db, get_data_db, get_mongo_client
from sleeve import dividend_lowturn as dividend
from sleeve import quality_lowrisk as quality
from sleeve.universe import grid_of, load_pit_members, load_trade_dates

DEFAULT_START = "20240101"
DEFAULT_END = "20251231"
OVERLAP_GATE = 0.95
#: The live ``top_n_buffer`` quality activation uses holding_buffer_n=40.
DEFAULT_HOLD_BUFFER_N = 40


def _buffered_select(
    ranked: Sequence[str],
    held: Sequence[str],
    *,
    top_n: int,
    hold_n: int,
) -> List[str]:
    """Mirror ``portfolio.construction._order_with_buffer`` + truncation.

    Held names inside the first ``hold_n`` of the published ranking are
    promoted; the rest of the ranking fills the book. Buyability/exclusions are
    not modelled here, so this is a plan-level approximation.
    """
    held_set = set(held)
    keep = [
        symbol
        for index, symbol in enumerate(ranked)
        if index < hold_n and symbol in held_set
    ]
    rest = [
        symbol
        for index, symbol in enumerate(ranked)
        if not (index < hold_n and symbol in held_set)
    ]
    return (keep + rest)[:top_n]


def log(message: str, t0: Optional[float] = None) -> None:
    elapsed = f" ({time.time() - t0:.1f}s)" if t0 else ""
    print(f"[{time.strftime('%H:%M:%S')}]{elapsed} {message}", flush=True)


def _factor_diff_counts(
    fm1: pd.DataFrame,
    fm2: pd.DataFrame,
    factors: Sequence[str],
    *,
    atol: float = 1e-8,
) -> Dict[str, int]:
    merged = fm1.merge(fm2, on="symbol", how="outer", suffixes=("_fm1", "_fm2"))
    counts = {}
    for factor in factors:
        left = pd.to_numeric(merged.get(f"{factor}_fm1"), errors="coerce")
        right = pd.to_numeric(merged.get(f"{factor}_fm2"), errors="coerce")
        both = left.notna() & right.notna()
        diff = (left - right).abs()
        counts[factor] = int((both & (diff > atol)).sum())
    return counts


def quality_parity(
    app_db: Any,
    data_db: Any,
    start: str,
    end: str,
    *,
    hold_buffer_n: int = DEFAULT_HOLD_BUFFER_N,
) -> Dict[str, Any]:
    calendar = load_trade_dates(data_db, start, end)
    dates = grid_of(calendar, start, end, quality.STEP)
    rows: List[Dict[str, Any]] = []
    previous: Dict[str, Optional[List[str]]] = {"fm1": None, "fm2": None}
    previous_buffered: Dict[str, Optional[List[str]]] = {"fm1": None, "fm2": None}

    for date in dates:
        members = set(load_pit_members(data_db, quality.UNIVERSE_INDEX, date))
        if not members:
            rows.append({"date": date, "status": "no_pit_membership"})
            continue
        panels = {}
        results = {}
        for version in (quality.FACTOR_VERSION_FM1, quality.FACTOR_VERSION_FM2):
            panel = quality.load_panel(app_db, [date], version)
            panel = panel[panel.symbol.isin(members)]
            panels[version] = panel
            scored = panel.dropna(subset=list(quality.NEEDED))
            if len(scored) < quality.TOP_N * 2:
                results[version] = None
                continue
            pool, top, ranked = quality.select(scored)
            results[version] = (
                None
                if top is None
                else {
                    "pool_size": int(len(pool)),
                    "top": top.symbol.tolist(),
                    "ranked": (ranked if ranked is not None else top.symbol).tolist(),
                }
            )
        fm1, fm2 = results["fm1"], results["fm2"]
        if not fm1 or not fm2:
            rows.append(
                {
                    "date": date,
                    "status": "insufficient",
                    "fm1": fm1 is not None,
                    "fm2": fm2 is not None,
                }
            )
            continue

        top_overlap = len(set(fm1["top"]) & set(fm2["top"])) / float(quality.TOP_N)
        ranked_overlap = len(set(fm1["ranked"]) & set(fm2["ranked"])) / float(
            max(len(fm1["ranked"]), len(fm2["ranked"]))
        )
        turnovers: Dict[str, Optional[float]] = {}
        buffered_turnovers: Dict[str, Optional[float]] = {}
        for version, current in (("fm1", fm1), ("fm2", fm2)):
            previous_top = previous[version]
            turnovers[version] = (
                None
                if previous_top is None
                else len(set(previous_top) - set(current["top"])) / float(quality.TOP_N)
            )
            previous[version] = current["top"]

            prior_buffered = previous_buffered[version]
            current_buffered = (
                current["top"]
                if prior_buffered is None
                else _buffered_select(
                    current["ranked"],
                    prior_buffered,
                    top_n=quality.TOP_N,
                    hold_n=hold_buffer_n,
                )
            )
            buffered_turnovers[version] = (
                None
                if prior_buffered is None
                else len(set(prior_buffered) - set(current_buffered))
                / float(quality.TOP_N)
            )
            previous_buffered[version] = current_buffered

        factor_diffs = _factor_diff_counts(
            panels[quality.FACTOR_VERSION_FM1],
            panels[quality.FACTOR_VERSION_FM2],
            quality.NEEDED,
        )
        rows.append(
            {
                "date": date,
                "status": "ok",
                "fm1_pool": fm1["pool_size"],
                "fm2_pool": fm2["pool_size"],
                "top_overlap": top_overlap,
                "ranked_overlap": ranked_overlap,
                "top20_common": len(set(fm1["top"]) & set(fm2["top"])),
                "fm1_turnover": turnovers["fm1"],
                "fm2_turnover": turnovers["fm2"],
                "fm1_buffered_turnover": buffered_turnovers["fm1"],
                "fm2_buffered_turnover": buffered_turnovers["fm2"],
                "factor_diffs": factor_diffs,
                "fm1_only": sorted(set(fm1["top"]) - set(fm2["top"])),
                "fm2_only": sorted(set(fm2["top"]) - set(fm1["top"])),
            }
        )

    ok = [row for row in rows if row["status"] == "ok"]
    overlaps = [row["top_overlap"] for row in ok]
    turns = {
        version: [row[f"{version}_turnover"] for row in ok if row.get(f"{version}_turnover") is not None]
        for version in ("fm1", "fm2")
    }
    buffered_turns = {
        version: [
            row[f"{version}_buffered_turnover"]
            for row in ok
            if row.get(f"{version}_buffered_turnover") is not None
        ]
        for version in ("fm1", "fm2")
    }
    summary = {
        "dates": len(rows),
        "dates_ok": len(ok),
        "hold_buffer_n": hold_buffer_n,
        "dates_below_gate": [row for row in ok if row["top_overlap"] < OVERLAP_GATE],
        "top_overlap_mean": float(sum(overlaps) / len(overlaps)) if overlaps else None,
        "top_overlap_min": min(overlaps) if overlaps else None,
        "fm1_turnover_mean": float(sum(turns["fm1"]) / len(turns["fm1"])) if turns["fm1"] else None,
        "fm2_turnover_mean": float(sum(turns["fm2"]) / len(turns["fm2"])) if turns["fm2"] else None,
        "fm1_buffered_turnover_mean": (
            float(sum(buffered_turns["fm1"]) / len(buffered_turns["fm1"]))
            if buffered_turns["fm1"]
            else None
        ),
        "fm2_buffered_turnover_mean": (
            float(sum(buffered_turns["fm2"]) / len(buffered_turns["fm2"]))
            if buffered_turns["fm2"]
            else None
        ),
    }
    summary["all_overlap_ge_gate"] = not summary["dates_below_gate"]
    summary["turnover_not_worse"] = (
        summary["fm2_turnover_mean"] is not None
        and summary["fm1_turnover_mean"] is not None
        and summary["fm2_turnover_mean"] <= summary["fm1_turnover_mean"] + 1e-9
    )
    summary["buffered_turnover_not_worse"] = (
        summary["fm2_buffered_turnover_mean"] is not None
        and summary["fm1_buffered_turnover_mean"] is not None
        and summary["fm2_buffered_turnover_mean"]
        <= summary["fm1_buffered_turnover_mean"] + 1e-9
    )
    return {"sleeve": "quality_lowrisk_v1", "rows": rows, "summary": summary}


def dividend_parity(
    app_db: Any,
    data_db: Any,
    start: str,
    end: str,
) -> Dict[str, Any]:
    calendar = load_trade_dates(data_db, start, end)
    dates = grid_of(calendar, start, end, dividend.STEP)
    rows: List[Dict[str, Any]] = []
    previous: Dict[str, Optional[List[str]]] = {"old": None, "pit": None}

    for date in dates:
        old_members = set(
            app_db["stock_scores"].distinct(
                "symbol", {"score_date": date, "index_codes": "hs300"}
            )
        )
        pit_members = set(load_pit_members(data_db, dividend.UNIVERSE_INDEX, date))
        old_candidates, old_top = dividend.select(data_db, date, old_members)
        new_candidates, new_top = dividend.select(data_db, date, pit_members)
        if old_top is None or new_top is None:
            rows.append(
                {
                    "date": date,
                    "status": "insufficient",
                    "old_members": len(old_members),
                    "pit_members": len(pit_members),
                    "old_ok": old_top is not None,
                    "pit_ok": new_top is not None,
                }
            )
            continue

        overlap = len(set(old_top.symbol) & set(new_top.symbol)) / float(dividend.TOP_N)
        turnovers: Dict[str, Optional[float]] = {}
        for label, current in (("old", old_top), ("pit", new_top)):
            previous_top = previous[label]
            turnovers[label] = (
                None
                if previous_top is None
                else len(set(previous_top) - set(current.symbol)) / float(dividend.TOP_N)
            )
            previous[label] = current.symbol.tolist()
        rows.append(
            {
                "date": date,
                "status": "ok",
                "old_members": len(old_members),
                "pit_members": len(pit_members),
                "member_symdiff": len(old_members ^ pit_members),
                "top_overlap": overlap,
                "top30_common": len(set(old_top.symbol) & set(new_top.symbol)),
                "old_pool": int(len(old_candidates)),
                "pit_pool": int(len(new_candidates)),
                "old_turnover": turnovers["old"],
                "pit_turnover": turnovers["pit"],
            }
        )

    ok = [row for row in rows if row["status"] == "ok"]
    overlaps = [row["top_overlap"] for row in ok]
    turns = {
        side: [row[f"{side}_turnover"] for row in ok if row.get(f"{side}_turnover") is not None]
        for side in ("old", "pit")
    }
    summary = {
        "dates": len(rows),
        "dates_ok": len(ok),
        "member_diff_dates": [row for row in ok if row["member_symdiff"] > 0],
        "dates_below_gate": [row for row in ok if row["top_overlap"] < OVERLAP_GATE],
        "top_overlap_mean": float(sum(overlaps) / len(overlaps)) if overlaps else None,
        "top_overlap_min": min(overlaps) if overlaps else None,
        "old_turnover_mean": float(sum(turns["old"]) / len(turns["old"])) if turns["old"] else None,
        "pit_turnover_mean": float(sum(turns["pit"]) / len(turns["pit"])) if turns["pit"] else None,
    }
    summary["all_overlap_ge_gate"] = not summary["dates_below_gate"]
    summary["turnover_not_worse"] = (
        summary["pit_turnover_mean"] is not None
        and summary["old_turnover_mean"] is not None
        and summary["pit_turnover_mean"] <= summary["old_turnover_mean"] + 1e-9
    )
    return {"sleeve": "dividend_lowturn_v1", "rows": rows, "summary": summary}


def _table(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for row in rows:
        out.append("| " + " | ".join("" if value is None else str(value) for value in row) + " |")
    return "\n".join(out)


def _fmt(value: Any) -> str:
    return "-" if value is None else f"{float(value):.4f}"


def write_report(report: Dict[str, Any], out_dir: str) -> Tuple[str, str]:
    os.makedirs(out_dir, exist_ok=True)
    stem = f"sleeve_parity_{report['window']['start']}_{report['window']['end']}_{time.strftime('%Y%m%d_%H%M%S')}"
    json_path = os.path.join(out_dir, f"{stem}.json")
    md_path = os.path.join(out_dir, f"{stem}.md")
    with open(json_path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=2, default=str)

    lines = [
        "# sleeve parity: fm1 vs fm2 / old vs PIT",
        "",
        f"- 窗口：`{report['window']['start']}` .. `{report['window']['end']}`",
        f"- 生成时间：{report['generated_at']}",
        "",
    ]

    quality_report = report.get("quality")
    if quality_report:
        summary = quality_report["summary"]
        lines.extend(
            [
                "## quality_lowrisk_v1：fm1 vs fm2",
                "",
                _table(
                    ["项", "值"],
                    [
                        ("调仓日", f"{summary['dates_ok']} / {summary['dates']}"),
                        ("top20 重叠均值", _fmt(summary["top_overlap_mean"])),
                        ("top20 重叠最小值", _fmt(summary["top_overlap_min"])),
                        ("低于 95% 的日期", len(summary["dates_below_gate"])),
                        ("fm1 换手均值", _fmt(summary["fm1_turnover_mean"])),
                        ("fm2 换手均值", _fmt(summary["fm2_turnover_mean"])),
                        (f"fm1 buffered 换手（hold={summary['hold_buffer_n']}）", _fmt(summary["fm1_buffered_turnover_mean"])),
                        (f"fm2 buffered 换手（hold={summary['hold_buffer_n']}）", _fmt(summary["fm2_buffered_turnover_mean"])),
                        ("全部 ≥95%", summary["all_overlap_ge_gate"]),
                        ("换手未恶化", summary["turnover_not_worse"]),
                        ("buffered 换手未恶化", summary["buffered_turnover_not_worse"]),
                    ],
                ),
                "",
            ]
        )
        rows = [row for row in quality_report["rows"] if row["status"] == "ok"]
        if rows:
            lines.append(
                _table(
                    ["日期", "fm1 pool", "fm2 pool", "top20 重叠", "ranked60 重叠", "fm1 换手", "fm2 换手", "fm1 buffered", "fm2 buffered", "fm2 差异因子"],
                    [
                        (
                            row["date"],
                            row["fm1_pool"],
                            row["fm2_pool"],
                            _fmt(row["top_overlap"]),
                            _fmt(row["ranked_overlap"]),
                            _fmt(row["fm1_turnover"]),
                            _fmt(row["fm2_turnover"]),
                            _fmt(row["fm1_buffered_turnover"]),
                            _fmt(row["fm2_buffered_turnover"]),
                            ", ".join(f"{k}:{v}" for k, v in row["factor_diffs"].items() if v) or "-",
                        )
                        for row in rows
                    ],
                )
            )
            lines.append("")
        if summary["dates_below_gate"]:
            lines.append("### top20 重叠 <95% 的日期")
            lines.append("")
            lines.append(
                _table(
                    ["日期", "重叠", "fm1 独有", "fm2 独有", "差异因子"],
                    [
                        (
                            row["date"],
                            _fmt(row["top_overlap"]),
                            ", ".join(row["fm1_only"]),
                            ", ".join(row["fm2_only"]),
                            ", ".join(f"{k}:{v}" for k, v in row["factor_diffs"].items() if v) or "-",
                        )
                        for row in summary["dates_below_gate"]
                    ],
                )
            )
            lines.append("")

    dividend_report = report.get("dividend")
    if dividend_report:
        summary = dividend_report["summary"]
        lines.extend(
            [
                "## dividend_lowturn_v1：old membership vs PIT",
                "",
                _table(
                    ["项", "值"],
                    [
                        ("调仓日", f"{summary['dates_ok']} / {summary['dates']}"),
                        ("成员有差异的日期", len(summary["member_diff_dates"])),
                        ("top30 重叠均值", _fmt(summary["top_overlap_mean"])),
                        ("top30 重叠最小值", _fmt(summary["top_overlap_min"])),
                        ("低于 95% 的日期", len(summary["dates_below_gate"])),
                        ("old 换手均值", _fmt(summary["old_turnover_mean"])),
                        ("PIT 换手均值", _fmt(summary["pit_turnover_mean"])),
                        ("全部 ≥95%", summary["all_overlap_ge_gate"]),
                        ("换手未恶化", summary["turnover_not_worse"]),
                    ],
                ),
                "",
            ]
        )
        rows = [row for row in dividend_report["rows"] if row["status"] == "ok"]
        if rows:
            lines.append(
                _table(
                    ["日期", "old 成员", "PIT 成员", "成员对称差", "top30 重叠", "old 换手", "PIT 换手"],
                    [
                        (
                            row["date"],
                            row["old_members"],
                            row["pit_members"],
                            row["member_symdiff"],
                            _fmt(row["top_overlap"]),
                            _fmt(row["old_turnover"]),
                            _fmt(row["pit_turnover"]),
                        )
                        for row in rows
                    ],
                )
            )
            lines.append("")

    lines.append("## 口径说明")
    lines.append("")
    lines.append(
        "quality 的 fm1/fm2 差异预期集中在 express 公告后的边界日：fm1 的 backfill "
        "事件列表没有 `earnings_express.ann_date`，fm2 是 express-aware。"
        "dividend 不读 factor_panel，本对比只隔离 universe 来源；daily-basic 数据相同。"
    )
    lines.append("")
    lines.append("本报告由 `tools/sleeve_parity.py` 生成；未写 `sleeve_shadow` 或 `model_predictions`。")

    with open(md_path, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")
    return md_path, json_path


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default=DEFAULT_START)
    parser.add_argument("--end", default=DEFAULT_END)
    parser.add_argument("--sleeve", choices=("both", "quality", "dividend"), default="both")
    parser.add_argument("--hold-buffer-n", type=int, default=DEFAULT_HOLD_BUFFER_N)
    parser.add_argument("--out-dir", default="reports/sleeve_parity")
    args = parser.parse_args(argv)

    t0 = time.time()
    client = get_mongo_client()
    app_db = get_app_db(client)
    data_db = get_data_db(client)
    report: Dict[str, Any] = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S %Z"),
        "window": {"start": args.start, "end": args.end},
    }
    if args.sleeve in ("both", "quality"):
        log("quality_lowrisk_v1 fm1 vs fm2", t0)
        report["quality"] = quality_parity(
            app_db,
            data_db,
            args.start,
            args.end,
            hold_buffer_n=args.hold_buffer_n,
        )
        log(f"quality summary={report['quality']['summary']}", t0)
    if args.sleeve in ("both", "dividend"):
        log("dividend_lowturn_v1 old vs PIT membership", t0)
        report["dividend"] = dividend_parity(app_db, data_db, args.start, args.end)
        log(f"dividend summary={report['dividend']['summary']}", t0)

    md_path, json_path = write_report(report, args.out_dir)
    log(f"report: {md_path}", t0)
    log(f"json:   {json_path}", t0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
