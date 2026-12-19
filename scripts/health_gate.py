#!/usr/bin/env python3
"""
HEALTH GATE -- the last step of every nightly run (added 2026-10-10).

Why: from Oct 2 to Oct 10, 2026 the absentee-owner step crashed every night
and the probate crawl was stuck on empty pages, and nobody found out for
8 days. This step makes the run FAIL (red X + GitHub's failure email/push)
whenever something is broken or quietly stuck, with a plain-English reason
at the top of the log.

Checks (each one is a real failure seen before, or a source going silent):
  1. Every nightly source logged a finished run in the last 30 hours.
  2. The weekly foreclosure source logged a run in the last 8 days.
  3. Probate is not stuck: the "found cases but saved no estates" pattern
     (empty county pages counted as cases) three nights running.
  4. The call-list export files were written in the last 30 hours.
  5. City permit inspection checks are not more than 10 days stale.
Read-only: it never changes a lead.
"""
import os
import re
import sys

import psycopg2
import lead_common  # noqa: F401  database safety: login retry, 20-min timeout, no-op schema checks never lock

NIGHTLY_SOURCES = {
    "tax_sale": "Tax sale",
    "redemption_period": "Repeat tax delinquent",
    "building_permits": "City permits",
    "absentee_owner": "Owner details (absentee, mailing address, sold)",
    "probate": "Probate",
    "code_violation": "Code violations",
    "qa_check": "Nightly QA check (dead / wrong information)",
    "skiptrace_intake": "Skip-trace results import",
    "skiptrace_followup": "Skip-trace follow-up (fixed / needs human / errors)",
    "dnc_scrub": "Do Not Call scrub (texting list)",
}
WEEKLY_SOURCES = {"foreclosure_mie": "Foreclosure auctions"}


def check(conn):
    problems = []
    with conn.cursor() as cur:
        for src, label in NIGHTLY_SOURCES.items():
            cur.execute(
                "select max(run_at) from source_runs where source_name = %s "
                "and run_at > now() - interval '30 hours' and coalesce(notes, '') not like 'blocked%%'",
                (src,))
            if cur.fetchone()[0] is None:
                problems.append(f"{label} ({src}) has not finished a run in the last 30 hours.")
        for src, label in WEEKLY_SOURCES.items():
            cur.execute("select max(run_at) from source_runs where source_name = %s "
                        "and run_at > now() - interval '8 days'", (src,))
            if cur.fetchone()[0] is None:
                problems.append(f"{label} ({src}) has not run in the last 8 days.")

        # Probate stuck pattern: many "found" cases, zero estates saved, 3 runs in a row
        cur.execute("select notes from source_runs where source_name = 'probate' "
                    "and notes like 'ok:%%' order by run_at desc limit 3")
        notes = [r[0] for r in cur.fetchall()]
        def stuck(n):
            f = re.search(r"found_cases:(\d+)", n or "")
            e = re.search(r"estate_leads:(\d+)", n or "")
            return bool(f and e and int(f.group(1)) >= 100 and int(e.group(1)) == 0)
        if len(notes) == 3 and all(stuck(n) for n in notes):
            problems.append("Probate looks stuck: 3 runs in a row found 100+ cases but saved no estates.")

        cur.execute("select max(updated_at) from storage.objects where bucket_id = 'lead-exports' "
                    "and name = 'house_leads.csv'")
        row = cur.fetchone()
        if not row or row[0] is None:
            problems.append("The call list house_leads.csv was not found in lead-exports.")
        else:
            cur.execute("select %s < now() - interval '30 hours'", (row[0],))
            if cur.fetchone()[0]:
                problems.append("The call lists were not rewritten in the last 30 hours.")

        try:
            cur.execute("select max(checked_at) from permit_inspection_checks")
            latest = cur.fetchone()[0]
        except Exception:
            conn.rollback()
            latest = None
            problems.append("City permit inspection checks could not be read.")
        else:
            if latest is None:
                problems.append("City permit inspection checks have never been recorded.")
            else:
                cur.execute("select %s < now() - interval '10 days'", (latest,))
                if cur.fetchone()[0]:
                    problems.append(
                        "City permit inspection checks are more than 10 days stale "
                        f"(newest check {latest.isoformat()})."
                    )
    return problems


def readiness_caveats(conn):
    """Report missing inputs without starting work or changing eligibility."""
    dnc_note = permits_note = None
    with conn.cursor() as cur:
        cur.execute("""
            select area_code
            from dnc_registry_files f cross join lateral unnest(f.area_codes) as ar(area_code)
            where area_code ~ '^[0-9]{3}$'
            group by area_code
            having not coalesce(max(f.uploaded_at) > now() - interval '31 days', false)
            order by area_code
        """)
        stale = [row[0] for row in cur.fetchall()]
        cur.execute("select exists(select 1 from dnc_registry_files where array_length(area_codes, 1) > 0)")
        if not cur.fetchone()[0]:
            dnc_note = "No Do Not Call registry files are recorded. Text eligibility is not established."
        elif stale:
            dnc_note = "Do Not Call registry files are stale for " + ", ".join(stale) + ". Existing texting holds stay in place."
        cur.execute("""
            select exists(
                select 1 from permit_inspection_checks
                where found is true and coalesce(error, '') = ''
                and checked_at > now() - interval '7 days'
            )
        """)
        if not cur.fetchone()[0]:
            permits_note = "No successful city permit inspection checks in the last seven days; current inspection eligibility is unverified."
    return [note for note in (dnc_note, permits_note) if note]


def main():
    db_url = os.environ.get("DATABASE_URL")
    if not db_url:
        print("DATABASE_URL is not set", file=sys.stderr)
        sys.exit(1)
    conn = psycopg2.connect(db_url)
    try:
        problems = check(conn)
        caveats = []
        if not problems:
            try:
                caveats = readiness_caveats(conn)
            except psycopg2.Error:
                # An ancillary read must not block the existing export workflow.
                conn.rollback()
                caveats = ["Do Not Call or permit readiness could not be verified."]
    finally:
        conn.close()
    if problems:
        print("SYSTEM HEALTH: PROBLEMS FOUND")
        for p in problems:
            print(f"::error::{p}")
            print(f"  - {p}")
        sys.exit(1)
    print("SYSTEM HEALTH: scheduled-source and call-list export freshness checks passed.")
    for note in caveats:
        print(f"::warning::{note}")
    print("A current export is not proof of an eligible SMS or dialer queue.")


if __name__ == "__main__":
    main()
