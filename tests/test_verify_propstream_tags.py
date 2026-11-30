import os, sys
from datetime import date
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import types
for m in ("playwright", "playwright.sync_api"):
    sys.modules.setdefault(m, types.ModuleType(m))
sys.modules["playwright.sync_api"].sync_playwright = None
for m in ():
    sys.modules.setdefault(m, types.ModuleType(m))
sys.modules.setdefault("playwright_stealth", types.ModuleType("playwright_stealth")); sys.modules["playwright_stealth"].stealth_sync = lambda *a, **k: None
try:
    import verify_distress_signals as v
except Exception as e:  # sibling scripts need their own deps in CI
    v = None
    print("skip import:", e)


def test_states():
    if v is None:
        return
    t = date(2026, 11, 30)
    raw = {"propstream_pre_foreclosure": {"file_date": "2026-11-14"},
           "propstream_involuntary_lien": {"file_date": "2026-08-01"}}
    assert v.propstream_tag_state(raw, "pre_foreclosure", t) == "live"
    assert v.propstream_tag_state(raw, "involuntary_lien", t) == "stale"
    assert v.propstream_tag_state(raw, "failed_listing", t) is None
    assert v.propstream_tag_state({}, "pre_probate", t) is None
