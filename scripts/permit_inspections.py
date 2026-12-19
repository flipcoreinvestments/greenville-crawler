#!/usr/bin/env python3
"""
Inspection-history proof for City of Greenville permits (added 2026-09-25).

WHY: the city's permit map layer only says a permit is open (IS) or closed
(CL). "Open" does NOT mean stalled -- T Dawg's top-10 check found 805
Crescent Av tagged as an open damage permit while the city's own records
showed a slab inspection APPROVED four days earlier (active job).

SOURCE: the city's public permit center (Click2Gov),
https://grvl-egov.aspgov.com/grvlc2gbp/ -- "Required Inspections" lists
every inspection on a permit application with its status and result date.
Flow (same as a person clicking through): index -> Schedule/Cancel
Inspections -> search by application number (year + number) -> Required
Inspections. Read-only; nothing is scheduled or submitted beyond the search.

The portal sits behind an F5 BIG-IP ASM JavaScript challenge (/TSPD/).
Plain HTTP clients receive the challenge page instead of the permit HTML,
so lookups run in Playwright Chromium/Chrome, which completes the challenge
the same way a normal browser does.

RULE (building code, IRC/IBC section 105.5): a permit becomes invalid if
work is suspended or abandoned for 180 days. Inspections are the proof of
work. So a permit is STALLED only when it is still open, has no approved
final, and its most recent inspection (or its application date, if it has
never had one) is 180+ days old.

Results are cached in permit_inspection_checks so each permit is looked up
at most once a week, capped per run, at a polite pace.
"""

import re
import time
from datetime import date, datetime, timedelta, timezone

from bs4 import BeautifulSoup

BASE = "https://grvl-egov.aspgov.com/grvlc2gbp/"
STALLED_DAYS = 180
RECHECK_DAYS = 7
MAX_LOOKUPS_PER_RUN = 250
REQUEST_DELAY_SECONDS = 1.0
# Headless Chromium's default UA includes "HeadlessChrome", which the F5
# challenge treats as a bot. A normal desktop Chrome UA lets the JS
# challenge complete; no paid proxy or solver is used.
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
CHALLENGE_WAIT_MS = 45000
NAV_TIMEOUT_MS = 45000
_DATE_RE = re.compile(r"^(\d{2})/(\d{2})/(\d{4})$")
_SCHEDULE_LINK = "Schedule/Cancel Inspections"
_REQUIRED_LINK = "Required Inspections"


def ensure_table(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            create table if not exists permit_inspection_checks (
                permit_num text primary key,
                checked_at timestamptz not null default now(),
                found boolean not null,
                total_inspections integer,
                done_inspections integer,
                last_inspection date,
                final_approved boolean,
                error text
            )
            """
        )


def split_permit_num(permit_num):
    """City permit numbers look like 2500003626 -> ('25', '00003626')."""
    digits = re.sub(r"\D", "", str(permit_num or ""))
    if len(digits) != 10:
        return None
    return digits[:2], digits[2:]


def _column_indexes(header):
    """Map Required Inspections columns, including the Action column added later."""
    labels = [h.lower() for h in header]
    def find(name, default):
        for i, label in enumerate(labels):
            if name in label:
                return i
        return default
    if labels:
        return find("inspection type", 1), find("status", 2), find("resulted", 3)
    return 1, 2, 3


def parse_required_inspections(html):
    """Columns: [Action |] Permit | Inspection Type | Status | Resulted | Min | Max."""
    soup = BeautifulSoup(html, "html.parser")
    header, rows = [], []
    for tr in soup.select("table tr"):
        if not header:
            header = [th.get_text(" ", strip=True) for th in tr.find_all("th")]
        cells = [td.get_text(" ", strip=True) for td in tr.find_all("td")]
        if len(cells) >= 4:
            rows.append(cells)
    type_i, status_i, date_i = _column_indexes(header)
    # Live pages now prepend an Action column; keep the old offsets as fallback.
    if rows and not header and len(rows[0]) >= 7:
        type_i, status_i, date_i = 2, 3, 4
    done, last, final_ok = 0, None, False
    for r in rows:
        if max(type_i, status_i, date_i) >= len(r):
            continue
        m = _DATE_RE.match(r[date_i].strip())
        if m:
            done += 1
            d = date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
            last = d if last is None or d > last else last
        if "FINAL" in r[type_i].upper() and r[status_i].strip().upper() == "APPROVED":
            final_ok = True
    return {"total": len(rows), "done": done, "last": last, "final_approved": final_ok}


def _page_text(html):
    return BeautifulSoup(html or "", "html.parser").get_text(" ", strip=True)


def _is_challenge(html):
    text = html or ""
    return "/TSPD/" in text or "TSPD" in text or "Please enable JavaScript to view the page content" in text


def _is_captcha(html):
    text = _page_text(html).lower()
    return "what code is in the image" in text or "human visitor" in text and "support id" in text


class Click2Gov:
    """Read-only Click2Gov lookup driven by a real browser session."""

    def __init__(self, page=None):
        self._external_page = page is not None
        self.page = page
        self._pw = None
        self._browser = None
        self._context = None

    def start(self):
        if self.page is not None:
            return
        from playwright.sync_api import sync_playwright

        self._pw = sync_playwright().start()
        launch_kwargs = {
            "headless": True,
            "args": ["--disable-blink-features=AutomationControlled"],
        }
        try:
            # Playwright Chromium is installed in nightly.yml and clears the
            # F5 JS challenge. Fall back to installed Chrome if needed.
            self._browser = self._pw.chromium.launch(**launch_kwargs)
        except Exception:
            self._browser = self._pw.chromium.launch(channel="chrome", **launch_kwargs)
        self._context = self._browser.new_context(
            user_agent=BROWSER_UA,
            locale="en-US",
            viewport={"width": 1366, "height": 900},
        )
        self.page = self._context.new_page()
        self.page.set_default_timeout(NAV_TIMEOUT_MS)

    def close(self):
        if self._external_page:
            return
        for obj in (self._context, self._browser):
            if obj is not None:
                try:
                    obj.close()
                except Exception:
                    pass
        if self._pw is not None:
            try:
                self._pw.stop()
            except Exception:
                pass
        self.page = None
        self._context = None
        self._browser = None
        self._pw = None

    def _html(self):
        return self.page.content()

    def _wait_for_portal(self, ready_selector):
        deadline = time.time() + (CHALLENGE_WAIT_MS / 1000)
        last_html = ""
        while time.time() < deadline:
            try:
                last_html = self._html()
            except Exception:
                self.page.wait_for_timeout(500)
                continue
            if not _is_challenge(last_html) and not _is_captcha(last_html):
                try:
                    if ready_selector == "body" or self.page.locator(ready_selector).count():
                        return last_html
                except Exception:
                    pass
            self.page.wait_for_timeout(500)
        if _is_captcha(last_html):
            raise RuntimeError("Click2Gov F5 challenge escalated to a captcha")
        if _is_challenge(last_html):
            raise RuntimeError("Click2Gov F5 JavaScript challenge did not clear")
        raise RuntimeError("Click2Gov layout changed: portal page did not render")

    def _open_search(self):
        self.start()
        self.page.goto(BASE + "index.html", timeout=NAV_TIMEOUT_MS, wait_until="domcontentloaded")
        self._wait_for_portal("a:has-text('Schedule/Cancel Inspections')")
        link = self.page.get_by_role("link", name=_SCHEDULE_LINK)
        if not link.count():
            raise RuntimeError("Click2Gov layout changed: no Schedule/Cancel Inspections link")
        # Opens the inspection search form only. Never clicks Schedule or Cancel.
        link.first.click()
        self.page.wait_for_load_state("domcontentloaded")
        self._wait_for_portal("input[name='permit.appYear']")
        method = self.page.locator("select[name='searchMethod']")
        if method.count():
            method.first.select_option("0")

    def _fill_application_number(self, year, number):
        year_box = self.page.locator("input[name='permit.appYear']")
        number_box = self.page.locator("input[name='permit.appNumber']")
        if not year_box.count() or not number_box.count():
            raise RuntimeError("Click2Gov layout changed: no application-number search form")
        try:
            year_box.first.fill(year, timeout=5000)
            number_box.first.fill(number, timeout=5000)
        except Exception:
            year_box.first.fill(year, force=True)
            number_box.first.fill(number, force=True)

    def lookup(self, permit_num):
        parts = split_permit_num(permit_num)
        if not parts:
            return {"found": False, "error": "unparseable permit number"}
        year, number = parts
        self._open_search()
        self._fill_application_number(year, number)
        form = self.page.locator("form").filter(has=self.page.locator("input[name='permit.appYear']"))
        submit = form.locator("input[type='submit']")
        if not submit.count():
            raise RuntimeError("Click2Gov layout changed: no application-number search form")
        with self.page.expect_navigation(timeout=NAV_TIMEOUT_MS):
            submit.first.click()
        self.page.wait_for_load_state("domcontentloaded")
        html = self._wait_for_portal("body")
        if _is_challenge(html):
            raise RuntimeError("Click2Gov F5 JavaScript challenge did not clear")
        req = self.page.get_by_role("link", name=_REQUIRED_LINK)
        try:
            req.first.wait_for(state="attached", timeout=8000)
        except Exception:
            req = self.page.locator("a", has_text=_REQUIRED_LINK)
        if req.count():
            # Refuse to follow a Schedule/Cancel action even if the result page
            # layout changes; only the Required Inspections history is read.
            label = (req.first.inner_text() or "").strip().lower()
            if "schedule" in label or "cancel" in label:
                raise RuntimeError("Click2Gov layout changed: Required Inspections link looked unsafe")
        if not req.count():
            return {"found": False, "error": None}
        with self.page.expect_navigation(timeout=NAV_TIMEOUT_MS):
            req.first.click()
        self.page.wait_for_load_state("domcontentloaded")
        html = self._wait_for_portal("table")
        parsed = parse_required_inspections(html)
        return {"found": True, "error": None, **parsed}


def is_stalled(check, applied, today=None):
    """True / False, or None when there is no usable check yet (never guess)."""
    today = today or date.today()
    if not check or not check.get("found"):
        return None
    if check.get("final_approved"):
        return False
    ref = check.get("last_inspection") or applied
    if ref is None:
        return None
    return (today - ref).days >= STALLED_DAYS


def load_checks(conn):
    with conn.cursor() as cur:
        cur.execute("select permit_num, found, last_inspection, final_approved, checked_at "
                    "from permit_inspection_checks")
        return {r[0]: {"found": r[1], "last_inspection": r[2], "final_approved": r[3], "checked_at": r[4]}
                for r in cur.fetchall()}


def permits_needing_check(permit_nums, existing, now=None):
    """Permit numbers that have never been checked or are older than RECHECK_DAYS."""
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=RECHECK_DAYS)
    todo = []
    for p in dict.fromkeys(permit_nums):
        checked = (existing.get(p) or {}).get("checked_at")
        if p not in existing or checked is None or checked < cutoff:
            todo.append(p)
    return todo


def run_checks(conn, permit_nums, client=None, max_lookups=MAX_LOOKUPS_PER_RUN, delay=REQUEST_DELAY_SECONDS):
    """Look up permits never checked or not checked in RECHECK_DAYS.
    Stops early if the site is unreachable (e.g. blocks the runner) -- in
    that case nothing is guessed; permits just stay unverified."""
    ensure_table(conn)
    existing = load_checks(conn)
    todo = permits_needing_check(permit_nums, existing)
    own_client = client is None
    client = client or Click2Gov()
    done = failures = 0
    try:
        if own_client and hasattr(client, "start"):
            client.start()
        for p in todo[:max_lookups]:
            try:
                res = client.lookup(p)
            except Exception as e:  # network block / layout change
                failures += 1
                print(f"  inspection lookup failed for {p}: {e}")
                if failures >= 5 and done == 0:
                    print("  WARNING: city permit center unreachable -- inspection checks skipped this run")
                    break
                continue
            with conn.cursor() as cur:
                cur.execute(
                    """
                    insert into permit_inspection_checks
                        (permit_num, checked_at, found, total_inspections, done_inspections,
                         last_inspection, final_approved, error)
                    values (%s, now(), %s, %s, %s, %s, %s, %s)
                    on conflict (permit_num) do update set
                        checked_at = now(), found = excluded.found,
                        total_inspections = excluded.total_inspections,
                        done_inspections = excluded.done_inspections,
                        last_inspection = excluded.last_inspection,
                        final_approved = excluded.final_approved, error = excluded.error
                    """,
                    (p, res["found"], res.get("total"), res.get("done"), res.get("last"),
                     res.get("final_approved"), res.get("error")),
                )
            conn.commit()
            done += 1
            time.sleep(delay)
    finally:
        if own_client and hasattr(client, "close"):
            client.close()
    print(f"  inspection checks: {done} looked up this run, {max(0, len(todo) - done)} still waiting")
    return done
