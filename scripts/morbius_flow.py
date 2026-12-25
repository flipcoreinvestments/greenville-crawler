"""
MORBIUS LEAD-FLOW SAFEGUARDS (added 2026-11-10, Tala's rules from the morning meeting).

Pure helpers (no network, no database) so they can be tested on their own.
morbius_sync.py calls them.

  RELEASE      every 50 crawler leads Tala calls/updates releases the next 50
               hottest leads (was 100).
  BACKLOG      a lead is "behind" when its next call is overdue on the Power
               Dialer's own rhythm: the dialer re-queues a lead 2 days after the
               last call (Confidence 100) or 3 days (everyone else), so a lead
               untouched longer than that is behind. Leads the dialer finished
               with (tag "nurture") are not behind. If 100+ leads are behind, no
               new non-urgent leads are released or added to GHL.
  URGENT       only when 3+ independent sources confirm the situation AND
               Confidence is 100. Urgent leads always get through, all at once,
               even during a backlog pause.
  DEAD WEIGHT  6+ no-answer attempts and she never talked to them (the Power
               Dialer marks this with the tag "nurture" after 6 calls never
               reached; Morbius also counts GHL call logs, the "Call attempts"
               field and her "no answer" notes) -> GHL tag
               "delete in 5 days". If she removes the tag, the lead is kept for
               good. If the tag is still there after 5 days, the contact is
               backed up and removed from GHL.
  NEVER        a Do Not Call / opted-out contact is never tagged or deleted (it
               stays in GHL as Do Not Contact so it's never contacted again);
               a lead she talked to, or moved to an offer stage or beyond, is
               never tagged or deleted.

Names (Tala's standing rule, 2026-11-10): First/Last Name = the owner exactly as
on the deed, in normal First Last order, keeping middle names/initials and
Jr/Sr/III. A trust, estate, LLC or other entity owner -> First Name = the full
entity name, Last Name blank.
"""
import re
from datetime import datetime, timezone

from lead_common import owner_is_entity
from name_order import decide_order
from skiptrace_prep import _ORG_RE, _PARTICLES, _SUFFIXES, _TAG_RE

RELEASE_PER = 50            # leads called/updated per release
RELEASE_SIZE = 50           # leads released each time
BACKLOG_LIMIT = 100         # behind leads that pause new leads
HOT_DAYS = 2                # Power Dialer re-queue wait for Confidence 100
REQUEUE_DAYS = 3            # Power Dialer re-queue wait for everyone else
NURTURE_TAG = "nurture"     # the dialer stops calling and tags this
DEAD_NO_ANSWERS = 6
DELETE_TAG = "delete in 5 days"
DELETE_AFTER_DAYS = 5
URGENT_MIN_SOURCES = 3
URGENT_MIN_CONFIDENCE = 100
TALKED_SECONDS = 30         # a connected call this long counts as talking

DNC_TAGS = {"dnc", "dnd", "do not contact", "do not call", "opted out", "opt out", "opt-out", "stop"}
TALKED_TAGS = {"talked"}
NO_ANSWER_STATUSES = {"no-answer", "no_answer", "noanswer", "busy", "failed", "voicemail", "canceled",
                      "cancelled", "missed"}
# a note Tala logs after a cell-phone call nobody picked up: "no answer", "NA", "VM", "left voicemail"
NO_ANSWER_NOTE = re.compile(r"^\s*(no\s*answer|no\s*ans\b|na\b|n/a\b|vm\b|voice\s*mail|left\s*(a\s*)?(vm|voice\s*mail|message)"
                            r"|didn'?t\s*answer|did\s*not\s*answer|no\s*pick\s*up)", re.I)
ABBREV = {"LLC", "INC", "LP", "LLP", "PC", "PLLC", "LTD", "II", "III", "IV", "USA", "U/W", "DTD", "FBO"}
SMALL_WORDS = {"OF", "AND", "THE", "FOR"}
TRUSTISH = re.compile(r"\b(TRUST|TRUSTEE|TRUSTEES|U/W|REVOC|ESTATE)\b", re.I)


# ------------------------------------------------------------------ names
def _tokens(chunk):
    return re.findall(r"[A-Za-z][A-Za-z'\-]*\.?", chunk or "")


def _cap(w):
    w = w.strip()
    if len(w.strip(".")) == 1:
        return w.strip(".").upper()
    return "-".join("'".join(p.capitalize() for p in part.split("'")) for part in w.split("-"))


def _person(chunk):
    toks = [t.strip(".") if len(t.strip(".")) > 1 else t for t in _tokens(chunk)]
    toks = [t for t in toks if t]
    suf = [t for t in toks if t.upper().strip(".") in _SUFFIXES]
    toks = [t for t in toks if t.upper().strip(".") not in _SUFFIXES]
    if not toks:
        return "", ""
    while len(toks) > 2 and toks[0].upper() in _PARTICLES:
        toks = [toks[0] + " " + toks[1]] + toks[2:]
    sfx = " ".join(s.upper().strip(".").title() if s.upper().strip(".") in ("JR", "SR") else s.upper().strip(".")
                   for s in suf)
    if len(toks) == 1:
        return "", " ".join(x for x in (_cap(toks[0]), sfx) if x)
    first, last = decide_order(toks)
    rest = list(toks)
    for w in (first, last):
        if w in rest:
            rest.remove(w)
    # keep the middle names in the order the deed lists them
    given = " ".join(_cap(w) for w in [first] + rest)
    surname = " ".join(_cap(p) for p in last.split())
    return given, " ".join(x for x in (surname, sfx) if x)


def deed_name(owner_name):
    """Primary owner as on the deed -> (first, last).
    'SMITH JOHN A JR' -> ('John A', 'Smith Jr'); 'SMITH , JOHN ALLEN' -> ('John Allen', 'Smith');
    'SMITH FAMILY LIVING TRUST' -> ('Smith Family Living Trust', '')."""
    raw = " ".join((owner_name or "").split())
    if not raw:
        return "", ""
    if owner_is_entity(raw) or _ORG_RE.search(raw) or TRUSTISH.search(raw):
        words = []
        for i, w in enumerate(raw.split()):
            bare = w.upper().strip(".,")
            if bare in ABBREV:
                words.append(w.upper())
            elif i and bare in SMALL_WORDS:
                words.append(w.lower())
            else:
                words.append(_cap(w))
        return " ".join(words), ""
    # probate-court style "LAST , FIRST MIDDLE": the order is explicit
    m = re.match(r"^\s*([A-Za-z'\-]+(?:\s+[A-Za-z'\-]+)?)\s*,\s*([A-Za-z].*)$", raw)
    if m and "&" not in raw and "," not in m.group(2):
        toks = _tokens(m.group(2))
        suf = [t for t in toks if t.upper().strip(".") in _SUFFIXES]
        given = [t for t in toks if t.upper().strip(".") not in _SUFFIXES]
        sfx = " ".join(s.upper().strip(".").title() if s.upper().strip(".") in ("JR", "SR") else s.upper().strip(".")
                       for s in suf)
        last = " ".join(_cap(p) for p in m.group(1).split())
        return " ".join(_cap(w) for w in given), " ".join(x for x in (last, sfx) if x)
    name = _TAG_RE.sub(" ", raw)
    name = re.sub(r"\b(?:os|OS)\)|\s(?:os|OS)\b|\)", " ", name)
    name = re.sub(r"([a-z])([A-Z][a-z])", r"\1 & \2", name)
    chunks = [c.strip() for c in re.split(r"\s*[&,]\s*", name) if c.strip()]
    return _person(chunks[0] if chunks else "")


def second_owner(owner_name, first_last):
    """Second owner on the deed for the 'Name 2' field, same First Last format, or "".
    first_last: the primary owner's last name, used when the deed lists 'JANE M' with no surname."""
    raw = " ".join((owner_name or "").split())
    if not raw or owner_is_entity(raw) or _ORG_RE.search(raw) or TRUSTISH.search(raw):
        return ""
    name = _TAG_RE.sub(" ", raw)
    name = re.sub(r"\b(?:os|OS)\)|\s(?:os|OS)\b|\)", " ", name)
    name = re.sub(r"([a-z])([A-Z][a-z])", r"\1 & \2", name)
    chunks = [c.strip() for c in re.split(r"\s*&\s*", name) if c.strip()]
    if len(chunks) < 2:
        return ""
    toks = [t for t in _tokens(chunks[1]) if t.upper().strip(".") not in _SUFFIXES]
    # a co-owner the county cut off mid-name ("Jenn", "B") isn't worth showing
    if not toks or (len(toks) == 1 and len(toks[0]) <= 4):
        return ""
    if first_last and (len(toks) == 1 or (len(toks) == 2 and len(toks[1].strip(".")) == 1)):
        return " ".join([_cap(t) for t in toks] + [re.sub(r"\s+(Jr|Sr|II|III|IV|V)$", "", first_last)])
    f, l = _person(chunks[1])
    full = " ".join(x for x in (f, l) if x)
    return "" if full == " ".join(x for x in deed_name(owner_name) if x) else full


def deed_full_name(owner_name):
    """Everyone on the deed for the 'Sellers Name on Deed' field (Tala, 2026-11-11), First Last order:
    'SAMPLE JANE M & SAMPLE RICHARD T' -> 'Jane M Sample & Richard T Sample';
    a trust/estate/LLC keeps its full name. Written whether or not flow_live is on: it never
    touches First/Last Name, it only shows the deed owners on the card."""
    first, last = deed_name(owner_name)
    primary = " ".join(x for x in (first, last) if x)
    second = second_owner(owner_name, last)
    return f"{primary} & {second}" if primary and second else primary


# ------------------------------------------------------------------ activity
def parse_dt(v):
    if v in (None, ""):
        return None
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v / 1000 if v > 1e11 else v, tz=timezone.utc)
    s = str(v).strip()
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except ValueError:
        return None



# ---------------------------------------------------------------------------
# Isolated quality fix v2 (Dec 25, 2026) -- NOT DEPLOYED. Review copy only.
# Note classification: body pattern + author metadata. A userId alone never
# makes a note human, because bots act through Tala's GHL login.
# ---------------------------------------------------------------------------
TALA_USER_ID = "U4YQULwmXGlWgvc3Gr0p"
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WORKFLOW_DISP_RE = re.compile(r"^Last call result today:\s*(.*?)\s*(?:\|\s*)?(?:Working numbers:|$)", re.I | re.S)

_BOT_BODY_PATTERNS = [
    ("agent_signature", re.compile(r"\b(Morbius|Leon|Edwin|Robin Hood|Flo Rida|Alfred)\b", re.I)),
    ("logged_by", re.compile(r"\blogged by\b|\bnight run\b|\bnightly\b", re.I)),
    ("sms_blast", re.compile(r"SMS BLAST|\bblast\b", re.I)),
    ("their_story_backfill", re.compile(r"Here'?s the stitch|Their Story", re.I)),
    ("workflow_text", re.compile(r"\bworkflow\b|Opted out\. DND turned on|Removed from this card|Missed inbound call", re.I)),
    ("system_maintenance", re.compile(r"Inbox Cleanup|from backup|were merged into|Bad Number cleanup|Phone Fix|Line check|Tracerfy|county check|Probate filed|taken off the call lists|tagged (skiptrace|unverified|called-before)|Never-call number", re.I)),
    ("voice_ai", re.compile(r"AI Call with", re.I)),
    ("bot_iso_timestamp", re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")),
    ("call_log_mirror", re.compile(r"^(Outbound call|Call \d{4}-\d{2}-\d{2}:|Manual Calls)", re.I)),
]
_AUTOMATED_SOURCES = {"INTEGRATION", "WORKFLOW", "WORKFLOW_NEW", "VOICE_AI", "API", "PUBLIC_API"}
_AUTOMATED_CHANNELS = {"OAUTH", "ISTIO_MESH", "API"}


def _note_body(note):
    raw = _HTML_TAG_RE.sub(" ", str(note.get("bodyText") or note.get("body") or ""))
    return " ".join(raw.split()).strip()


def classify_note(note):
    """-> (kind, reason).
    kind:
      human_tala       Tala's own hand-typed note / call disposition (WEB_USER by Tala, no bot pattern)
      tala_disp_mirror workflow copy of the dialer Call Result she entered (not a separate touch)
      automated        anything written by a workflow, bot, integration, API or AI
    KNOWN LIMIT (accepted by Vladimir, Dec 25 2026): production reads notes via
    GET /contacts/{id}/notes, which returns userId but no createdBy. Without createdBy.source,
    Tala's own hand-typed notes fall to rule 5 and are treated as automated. That undercounts
    her notes and never overcounts bot notes. Acceptable until notes carry author metadata.

    Rules, in order:
      1. createdBy.source/channel shows integration, workflow, API or voice AI -> automated
         (unless it is the "Last call result today:" mirror, see 3).
      2. Body matches a bot pattern (signature, template, SMS BLAST, Their Story, bot timestamp) -> automated,
         even if the note carries Tala's userId.
      3. Body starts "Last call result today:" -> tala_disp_mirror.
      4. createdBy.source == WEB_USER and user == Tala and no bot pattern -> human_tala.
      5. Anything else (unknown author, other user, userId only) -> automated (uncertain = not human)."""
    if not isinstance(note, dict):
        return "automated", "not_a_note"
    cb = note.get("createdBy") or {}
    src = str(cb.get("source") or note.get("source") or "").upper()
    chan = str(cb.get("channel") or "").upper()
    uid = cb.get("userId") or note.get("userId") or note.get("user_id")
    body = _note_body(note)
    automated_author = src in _AUTOMATED_SOURCES or chan in _AUTOMATED_CHANNELS
    if _WORKFLOW_DISP_RE.match(body):
        return "tala_disp_mirror", "workflow_call_result_mirror"
    for name, rx in _BOT_BODY_PATTERNS:
        if rx.search(body):
            return "automated", ("bot_body:" if not automated_author else (src or chan) + ":") + name
    if automated_author:
        return "automated", (src or chan) + ":automated_author"
    if src == "WEB_USER" and uid == TALA_USER_ID:
        return "human_tala", "web_user_tala_hand_typed"
    if not src and uid == TALA_USER_ID:
        return "automated", "userid_only_no_source_uncertain"
    return "automated", "unknown_author"


def classify_note_kind(note):
    return classify_note(note)[0]


def workflow_disp_value(note):
    m = _WORKFLOW_DISP_RE.match(_note_body(note))
    if not m:
        return ""
    val = (m.group(1) or "").strip(" |")
    if not val or re.match(r"^Old card numbers only", val, re.I) or re.match(r"^All of the numbers", val, re.I):
        return ""
    return val


def summarize(contact, opps, notes, calls, offer_stage_ids, first_stage_id, confidence=0, call_attempts=0):
    """One GHL contact -> what Morbius needs to know about Tala's follow-up.
    calls: list of dicts {direction, status, duration, date} (outbound call log).
    confidence / call_attempts: the contact's Confidence and Power Dialer "Call attempts" fields.
    Returns dict(worked, open, past_offer, dnc, talked, nurture, hot, attempts, no_answers, last_touch)."""
    tags = {t.strip().lower() for t in (contact or {}).get("tags") or []}
    dnc = bool((contact or {}).get("dnd")) or bool(tags & DNC_TAGS)
    open_card = any((o.get("status") or "open") == "open" for o in opps) if opps else False
    past_offer = any(o.get("pipelineStageId") in offer_stage_ids for o in opps)
    moved = any((o.get("status") or "open") != "open"
                or (o.get("pipelineStageId") and first_stage_id and o.get("pipelineStageId") != first_stage_id)
                for o in opps)
    touches, no_ans, talked = [], 0, bool(tags & TALKED_TAGS)
    out_calls = [c for c in calls if (c.get("direction") or "outbound") == "outbound"]
    # v2: dedupe outbound calls by unique event ID (kept from v1)
    seen_call_ids = set()
    unique_out_calls = []
    for c in out_calls:
        eid = c.get("id") or f"{c.get('date')}|{c.get('status')}|{c.get('duration')}"
        if eid in seen_call_ids:
            continue
        seen_call_ids.add(eid)
        unique_out_calls.append(c)

    call_days = set()
    for c in unique_out_calls:
        d = parse_dt(c.get("date"))
        if d:
            touches.append(d)
            call_days.add(d.date().isoformat())
        st = (c.get("status") or "").strip().lower()
        dur = c.get("duration") or 0
        if st in NO_ANSWER_STATUSES:
            no_ans += 1
        elif st in ("completed", "answered", "in-progress") and dur >= TALKED_SECONDS:
            talked = True

    human_notes_cnt = 0
    disp_fallback_cnt = 0
    automated_notes_ignored = 0
    for n in notes:
        kind = classify_note_kind(n)
        d = parse_dt(n.get("dateAdded") or n.get("createdAt"))
        if kind == "human_tala":
            human_notes_cnt += 1
        elif kind == "tala_disp_mirror" and workflow_disp_value(n) and not (d and d.date().isoformat() in call_days):
            # her dialer disposition, copied by a workflow, on a day with no GHL call event
            # (she hand-dials from her own phone): counts once as her disposition
            disp_fallback_cnt += 1
        else:
            automated_notes_ignored += 1
            continue
        if d:
            touches.append(d)
        if NO_ANSWER_NOTE.match(_note_body(n)):
            no_ans += 1

    for o in opps:
        d = parse_dt(o.get("lastStageChangeAt") or o.get("lastStatusChangeAt"))
        if d and moved:
            touches.append(d)

    verified_human_events = len(unique_out_calls) + human_notes_cnt + disp_fallback_cnt
    attempts = max(verified_human_events, int(call_attempts or 0))
    if not talked:
        no_ans = max(no_ans, int(call_attempts or 0))
    seller_intent = 2 if moved else (1 if talked else 0)
    return dict(
        # v3 (Vladimir, Dec 25 2026): worked ONLY from unique human call event IDs or a real
        # pipeline stage move. Notes (even Tala's) and the dialer "Call attempts" field add to
        # attempts but never make a lead worked.
        worked=moved or len(unique_out_calls) > 0,
        worked_status=("worked_by_stage_move" if moved else
                       "worked_by_call" if unique_out_calls else
                       "notes_only_unverified" if (human_notes_cnt or disp_fallback_cnt) else
                       "not_worked"),
        open=open_card,
        past_offer=past_offer,
        dnc=dnc,
        talked=talked,
        nurture=NURTURE_TAG in tags,
        hot=int(confidence or 0) >= 100,
        attempts=attempts,
        no_answers=no_ans,
        last_touch=max(touches) if touches else None,
        unique_calls=len(unique_out_calls),
        human_notes=human_notes_cnt,
        disposition_fallbacks=disp_fallback_cnt,
        automated_notes_ignored=automated_notes_ignored,
        seller_intent=seller_intent,
    )


def is_behind(s, added_at, now):
    """Overdue for the next call on the Power Dialer rhythm: 2 days (Confidence 100) or 3 days since
    the last call / note / stage move, or since it was added if never touched. Done with = not behind."""
    if not s["open"] or s["dnc"] or s["past_offer"] or s.get("nurture"):
        return False
    since = s["last_touch"] or parse_dt(added_at)
    if since is None:
        return False
    gap = HOT_DAYS if s.get("hot") else REQUEUE_DAYS
    return (now - since).total_seconds() > gap * 86400


def dead_weight(s):
    """6+ no-answers (or the dialer's "nurture" tag) and never talked, not Do Not Call, not at an offer stage."""
    never_reached = s["no_answers"] >= DEAD_NO_ANSWERS or s.get("nurture")
    return bool(never_reached and not s["talked"] and not s["dnc"] and not s["past_offer"])


def is_urgent(conf, n_sources, past_deadline_reason):
    return (conf >= URGENT_MIN_CONFIDENCE and n_sources >= URGENT_MIN_SOURCES and not past_deadline_reason)


def earned_release(worked):
    return (worked // RELEASE_PER) * RELEASE_SIZE


# 2026-11-14 (Tala, Team Brain section 13): the release only hands out leads that can
# actually be traced -- a living person with a clean First + Last name. The Nov 14 release
# picked 50 by Confidence and 43 of them had no Personal Representative named.
_UNIT_RE = re.compile(r"(\bUNIT\b|\bAPT\b|\bAPARTMENT\b|\bSTE\b|\bSUITE\b|#\s*\w)", re.I)
_TRUST_RE = re.compile(r"\b(TRUST|TRUSTEES?|TRS)\b|\bL[/-]E(ST)?\b|\bLIFE\s+ESTATE\b", re.I)  # not "LE": a real surname
_NAME_OK = re.compile(r"^[A-Za-z][A-Za-z'\-]+$")


_TRUST_FILLER = {"joint", "family", "living", "revocable", "revoc", "irrevocable", "residential", "the",
                 "trust", "trustee", "trustees", "trs", "estate", "life", "and", "land", "in", "we", "of",
                 "declaration", "lane", "revoable", "rev"}
_SHORT_FIRST = {"al", "jo", "ed", "bo", "cy", "ty", "lu", "vi"}


def _trust_person_ok(first, last):
    """A trust / life-estate deed name that reads as one real person (2026-11-16)."""
    f, l = (first or "").strip(), (last or "").strip()
    if not (f and l and _NAME_OK.match(f) and _NAME_OK.match(l)):
        return False
    if len(f) < 2 or len(l) < 2 or f.lower() == l.lower():
        return False
    if len(f) == 2 and f.lower() not in _SHORT_FIRST:
        return False
    if f.lower() in _TRUST_FILLER or l.lower() in _TRUST_FILLER:
        return False
    return all(re.search(r"[aeiouy]", x, re.I) for x in (f, l))


def trace_block_reason(*, first, last, owner_name, address, owner_is_entity,
                       no_pr, pre_probate, deceased, estate_closed, contact_no_address=False):
    """None when the lead may be released for tracing, else a short plain reason.
    Probate: the court file's contact person (PR, or the applicant/affiant who filed) is
    traced at the address on the court file -- never the dead owner, never a guess."""
    if no_pr:
        return "probate with no living contact named on the court file yet"
    if contact_no_address:
        return "court file names a contact but no address for them"
    if estate_closed:
        return "estate already closed"
    if pre_probate or deceased:
        return "owner has died and no Personal Representative is named"
    if owner_is_entity:
        return "owned by a business, church or bank"
    if _TRUST_RE.search(owner_name or ""):
        # 2026-11-16 (Tala): trusts and life estates are traced through the person named on the deed
        # (the trustee / grantor, or the life tenant living there). Held only when no real person's
        # First + Last name can be read from the deed name.
        if re.match(r"\s*\d", owner_name or "") or not _trust_person_ok(first, last):
            return "trust or life estate with no person's name on the deed"
    if _UNIT_RE.search(address or ""):
        return "condo or apartment unit"
    if not (first and last and _NAME_OK.match(first) and _NAME_OK.match(last)):
        return "no clean First + Last name to trace"
    return None
