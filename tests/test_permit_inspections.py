#!/usr/bin/env python3
"""
Parser, cache, and notes checks for city permit inspection lookups.
No network and no database.

    python tests/test_permit_inspections.py
"""
import os
import sys
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

import permit_inspections as pi  # noqa: E402
import building_permits_ingest as bp  # noqa: E402

fails = []


def check(label, cond):
    if not cond:
        fails.append(label)


INSPECTION_HTML = """
<html><body>
<table>
<tr><th>Permit</th><th>Inspection Type</th><th>Status</th><th>Resulted</th><th>Min</th><th>Max</th></tr>
<tr><td>2500000808</td><td>SLAB</td><td>APPROVED</td><td>11/04/2026</td><td></td><td></td></tr>
<tr><td>2500000808</td><td>FINAL BUILDING</td><td>APPROVED</td><td>12/01/2026</td><td></td><td></td></tr>
<tr><td>2500000808</td><td>ELECTRIC</td><td>PENDING</td><td></td><td></td><td></td></tr>
</table>
</body></html>
"""

parsed = pi.parse_required_inspections(INSPECTION_HTML)
check("parses three inspection rows", parsed["total"] == 3)
check("counts dated results", parsed["done"] == 2)
check("keeps latest inspection date", parsed["last"] == date(2026, 12, 1))
check("detects approved final", parsed["final_approved"] is True)

ACTION_HTML = """
<html><body>
<table>
<tr><th>Action</th><th>Permit</th><th>Inspection Type</th><th>Status</th><th>Resulted</th><th>Min</th><th>Max</th></tr>
<tr><td>collapsed</td><td>BUILDING, COMMERCIAL</td><td>BLD, SLAB</td><td>APPROVED</td><td>07/13/2026</td><td>10</td><td>1,000</td></tr>
<tr><td>collapsed</td><td>BUILDING, COMMERCIAL</td><td>BLD COM, FINAL</td><td>APPROVED</td><td>12/01/2026</td><td>1,000</td><td>0</td></tr>
<tr><td>collapsed</td><td></td><td>ELEC, COM, FINAL</td><td></td><td></td><td>1,000</td><td>0</td></tr>
</table>
</body></html>
"""
parsed_action = pi.parse_required_inspections(ACTION_HTML)
check("parses rows that include an Action column", parsed_action["total"] == 3)
check("reads Resulted dates after the Action column", parsed_action["done"] == 2)
check("keeps latest date with Action column", parsed_action["last"] == date(2026, 12, 1))
check("detects approved final with Action column", parsed_action["final_approved"] is True)

check("splits a 10-digit permit", pi.split_permit_num("2500000808") == ("25", "00000808"))
check("rejects a short permit", pi.split_permit_num("123") is None)

check("detects F5 challenge markup", pi._is_challenge("<html>/TSPD/challenge</html>"))
check("detects captcha copy", pi._is_captcha("What code is in the image? Your support ID is: 1"))
check("real portal html is not a challenge", not pi._is_challenge("<a>Schedule/Cancel Inspections</a>"))

now = datetime(2026, 12, 19, tzinfo=timezone.utc)
existing = {
    "2500000808": {"checked_at": now - timedelta(days=2)},
    "2500000001": {"checked_at": now - timedelta(days=8)},
}
todo = pi.permits_needing_check(["2500000808", "2500000001", "2500000002"], existing, now=now)
check("skips a check newer than 7 days", "2500000808" not in todo)
check("rechecks a stale permit", "2500000001" in todo)
check("looks up a never-seen permit", "2500000002" in todo)

notes_ok = bp.format_run_notes(True, True, 10, 10, 0, inspections_done=12, checks_needed=True)
check("records completed inspection count", "ok (inspections_done:12)" in notes_ok)
notes_down = bp.format_run_notes(True, False, 0, 10, 3, inspections_done=0, checks_needed=True)
check("flags unreachable inspections", notes_down.startswith("inspections_unreachable"))
notes_fresh = bp.format_run_notes(True, True, 10, 10, 0, inspections_done=0, checks_needed=False)
check("zero lookups is ok when nothing was due", notes_fresh.startswith("ok (inspections_done:0)"))
check("fetch failure stays explicit", bp.format_run_notes(False, False, 0, 0, 0) == "fetch failed")

if fails:
    print("FAILED:")
    for f in fails:
        print(" ", f)
    sys.exit(1)
print("ok")
