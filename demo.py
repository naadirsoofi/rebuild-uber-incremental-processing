"""Run the writers and every kind of consumer under load and print what happened."""
from __future__ import annotations

import argparse
import sys

from incremental.load import SHIPPED_ISOLATION, SHIPPED_STRATEGY, run_load


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="RebuildIncrementalProcessing")
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--seconds", type=float, default=20.0)
    parser.add_argument("--fail-rate", type=float, default=0.1, help="share of batches that roll back")
    args = parser.parse_args()

    report = run_load(args.database, args.writers, args.seconds, args.fail_rate)
    c = report.counts
    print()
    print(f"Writers:  {c.get('commits', 0)} commits, {c.get('rolled_back', 0)} rolled back, "
          f"{c.get('inserts', 0)} new trips, {c.get('late_arrivals', 0)} late arrivals, "
          f"{c.get('completions', 0)} completions, {c.get('adjustments', 0)} fare adjustments, "
          f"{c.get('deletes', 0)} deletes")
    print(f"Errors: {c.get('errors', 0)}   Deadlock retries: {c.get('deadlock_retries', 0)}")
    print(f"Source: {report.trips} live trips in {report.groups} city-day groups, "
          f"{report.source_lost_or_wrong} lost or wrong")
    print()
    print(f"{'Consumer':<20}{'Pulls':>7}{'Changes':>9}{'Missed':>8}{'Phantom':>9}{'Torn':>6}"
          f"{'Totals off':>12}{'Groups/pull':>13}")
    for r in report.consumers:
        print(f"{r.name:<20}{r.pulls:>7}{r.changes:>9}{r.missed:>8}{r.phantom:>9}{r.torn:>6}"
              f"{r.totals_off:>12}{r.groups_recomputed / max(r.pulls, 1):>13.0f}")
    for sample in report.error_samples:
        print(f"  {sample}")
    print()
    print(f"{'PASS' if report.ok else 'FAIL'} (the {SHIPPED_STRATEGY} consumer under {SHIPPED_ISOLATION} must be clean)")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
