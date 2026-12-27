#!/usr/bin/env python3
"""Run and publish the migrated sleeves.

Cron (quant-portfolio, Asia/Shanghai)::

    19:05  quality_lowrisk_v1 (fm2)
    19:10  dividend_lowturn_v1 (PIT hs300)
    23:59  both (safety net after the 23:55 panel)

The quality sleeve is pinned to ``fm2``; it writes a versioned
``sleeve_shadow`` record and publishes ``sleeve-quality-lowrisk-v2``. The
dividend sleeve keeps its existing model id and now uses PIT hs300 members.

    python tools/run_sleeves.py --sleeve both
    python tools/run_sleeves.py --sleeve quality --factor-version fm2 --dry-run
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from typing import List, Optional, Sequence

from portfolio.db import get_app_db, get_data_db, get_mongo_client
from sleeve import dividend_lowturn as dividend
from sleeve import hs300_3factor as hs300_3f
from sleeve import hs300_3factor_conditional as hs300_3f_cond
from sleeve import quality_lowrisk as quality
from sleeve.universe import trading_calendar


def _gap(calendar: Sequence[str], start: Optional[str], end: str) -> Optional[int]:
    if not start or start not in calendar or end not in calendar:
        return None
    return calendar.index(end) - calendar.index(start)


def run_quality(
    app_db,
    data_db,
    client,
    date: str,
    calendar: Sequence[str],
    *,
    factor_version: str,
    force: bool,
    dry_run: bool,
) -> int:
    last = quality.latest_record(app_db, date, factor_version)
    gap = _gap(calendar, (last or {}).get("rebalance_date"), date)
    due = force or last is None or gap is None or gap >= quality.STEP
    print(
        f"quality {factor_version}: last={None if not last else last['rebalance_date']} "
        f"gap={gap} due={due}",
        flush=True,
    )
    if due:
        result, docs = quality.run(
            app_db,
            data_db,
            [date],
            factor_version=factor_version,
            dry_run=dry_run,
        )
        print(f"quality {factor_version}: run={result}", flush=True)
    if not dry_run:
        published = quality.publish_daily(
            app_db,
            client,
            date,
            factor_version=factor_version,
        )
        print(f"quality {factor_version}: publish={published}", flush=True)
    return 0


def run_dividend(
    app_db,
    data_db,
    client,
    date: str,
    calendar: Sequence[str],
    *,
    force: bool,
    dry_run: bool,
) -> int:
    last = dividend.latest_record(app_db, date)
    gap = _gap(calendar, (last or {}).get("rebalance_date"), date)
    due = force or last is None or gap is None or gap >= dividend.STEP
    print(
        f"dividend: last={None if not last else last['rebalance_date']} "
        f"gap={gap} due={due}",
        flush=True,
    )
    if due:
        written, _ = dividend.run(app_db, data_db, [date], dry_run=dry_run)
        print(f"dividend: run records={written}", flush=True)
    if not dry_run:
        published = dividend.publish_daily(app_db, client, date)
        print(f"dividend: publish={published}", flush=True)
    return 0


def run_hs300_3factor(
    app_db,
    data_db,
    client,
    date: str,
    calendar: Sequence[str],
    *,
    force: bool,
    dry_run: bool,
) -> int:
    """Publish the hs300 3-factor ranking daily (two activations, 10d/20d cadence)."""
    last = hs300_3f.latest_record(app_db, date)
    due = force or last is None or (last or {}).get("rebalance_date") != date
    print(
        f"hs300_3factor: last={None if not last else last['rebalance_date']} due={due}",
        flush=True,
    )
    if due:
        written, _ = hs300_3f.run(app_db, data_db, [date], dry_run=dry_run)
        print(f"hs300_3factor: run records={written}", flush=True)
    if not dry_run:
        published = hs300_3f.publish_daily(app_db, client, date)
        print(f"hs300_3factor: publish={published}", flush=True)
    return 0


def run_hs300_3factor_conditional(
    app_db,
    data_db,
    client,
    date: str,
    calendar: Sequence[str],
    *,
    force: bool,
    dry_run: bool,
) -> int:
    """Advance the event-driven hs300 sleeve and publish today's target daily."""
    last = hs300_3f_cond.latest_record(app_db, date)
    due = force or last is None or (last or {}).get("rebalance_date") != date
    print(
        f"hs300_3factor_conditional: last={None if not last else last['rebalance_date']} due={due}",
        flush=True,
    )
    if due:
        written, _ = hs300_3f_cond.run(app_db, data_db, [date], dry_run=dry_run)
        print(f"hs300_3factor_conditional: run records={written}", flush=True)
    if not dry_run:
        published = hs300_3f_cond.publish_daily(app_db, client, date)
        print(f"hs300_3factor_conditional: publish={published}", flush=True)
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default=dt.date.today().strftime("%Y%m%d"))
    parser.add_argument(
        "--sleeve",
        choices=("both", "quality", "dividend", "hs300_3factor", "hs300_3factor_conditional"),
        default="both",
    )
    parser.add_argument("--factor-version", default=quality.FACTOR_VERSION_FM2)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    client = get_mongo_client()
    app_db = get_app_db(client)
    data_db = get_data_db(client)
    calendar = trading_calendar(data_db)
    if args.date not in calendar:
        print(f"{args.date}: not a completed trading date; nothing to do")
        return 0

    if args.sleeve in ("both", "quality"):
        run_quality(
            app_db,
            data_db,
            client,
            args.date,
            calendar,
            factor_version=args.factor_version,
            force=args.force,
            dry_run=args.dry_run,
        )
    if args.sleeve in ("both", "dividend"):
        run_dividend(
            app_db,
            data_db,
            client,
            args.date,
            calendar,
            force=args.force,
            dry_run=args.dry_run,
        )
    if args.sleeve in ("both", "hs300_3factor"):
        run_hs300_3factor(
            app_db,
            data_db,
            client,
            args.date,
            calendar,
            force=args.force,
            dry_run=args.dry_run,
        )
    if args.sleeve in ("both", "hs300_3factor_conditional"):
        run_hs300_3factor_conditional(
            app_db,
            data_db,
            client,
            args.date,
            calendar,
            force=args.force,
            dry_run=args.dry_run,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
