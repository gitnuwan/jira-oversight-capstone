#!/usr/bin/env python3
"""
extract_jira_sample.py
----------------------
Builds the analysis dataset for the capstone:
  "Human Oversights in Requirements Change and Scope Control in Software Projects"

Source: The Public Jira Dataset (Montgomery, Lueders & Maalej, 2022, MSR '22),
restored into a local MongoDB.

What it does
  Pass 1  Streams every requirement-type issue (Story, New Feature, Improvement,
          Epic, ...) in the chosen repositories, detects SCOPE-CHANGE EVENTS in the
          changelog, and measures OVERSIGHT TRACES around each event.
  Pass 2  Draws a reproducible, stratified PURPOSIVE SAMPLE of information-rich
          cases and exports each one as a chronological case record for manual
          directed content analysis.

Outputs (folder given by --out)
  1_population_summary.csv   descriptive statistics per repository (quantitative layer)
  2_candidate_issues.csv     one row per requirement-type issue with indicators
  3_sample_coding_sheet.csv  the purposive sample + empty a-priori code columns
  4_sample_cases.md          readable case records (description, changes, comments)
  4_sample_cases.jsonl       same cases, machine-readable
  5_sampling_log.txt         criteria, counts, seed: paste into the methodology chapter

Usage
  python extract_jira_sample.py --inspect                 # check DB/collections/structure first
  python extract_jira_sample.py --limit 2000              # quick test run
  python extract_jira_sample.py                           # full run (can take 30-90 min)
  python extract_jira_sample.py --repos Apache RedHat --per-repo 50 --seed 7

Requires: pip install pymongo
"""
import argparse
import bisect
import csv
import json
import random
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

# --------------------------------------------------------------------------- #
# Configuration: every operational definition lives here so it can be cited.  #
# --------------------------------------------------------------------------- #

# Vendor/organisation-run trackers + Apache (community governance) for contrast.
# Excluded by default: Mojang & SecondLife (game bug reports from players),
# MariaDB & Mindville (stale 2021 snapshots), tiny/niche trackers.
# "Jira" (Atlassian's public tracker) is excluded: 99.9% of its requirement-type
# issues are public "Suggestion" tickets in a vote-to-prioritise intake funnel
# ("gathering interest", "Low Engagement", "Timed out"), not project scope work.
DEFAULT_REPOS = ["Apache", "RedHat", "MongoDB", "Qt", "Spring"]

# Requirement-type issues only. Bugs are defects, not requirement changes.
# "Suggestion" and "Wish" are public intake requests, excluded by default
# (use --include-suggestions to add them back).
REQ_TYPES = [
    "story", "user story", "new feature", "feature", "feature request",
    "improvement", "enhancement", "epic", "requirement",
]
SUGGESTION_TYPES = ["suggestion", "wish"]

# COMMITMENT POINT = first move into a "work" status: not one of these
# pre-work states and not a terminal state. (Status values taken from --inspect.)
OPEN_STATES = {
    "open", "new", "to do", "todo", "backlog", "product backlog", "plan",
    "needs triage", "triage", "triage needed", "awaiting triage", "waiting for triage",
    "untriaged", "submitted", "draft", "funnel", "analysis", "reported",
    "needs info", "needs more info", "need more info", "waiting for user",
    "waiting for user input", "waiting for reporter", "waiting for feedback",
    "needs scheduling", "scheduled", "investigating", "to be evaluated",
    "selected for development", "ready", "ready for work", "accepted", "assigned",
    "on hold", "blocked", "waiting (blocked)", "waiting for infra", "reopened",
    "gathering interest", "under consideration", "future consideration",
    "to be reviewed", "productization backlog", "release backlog", "needs scope",
    "schedulable", "researching", "pending triage", "todo (review)",
}
TERMINAL_STATES = {
    "resolved", "closed", "done", "withdrawn", "obsolete", "verified",
    "implemented", "deployed", "not being considered", "waiting for release",
}

# Resolutions meaning the requested scope was rejected, deferred or cut.
REJECT_RES = {
    "won't fix", "won't do", "wont fix", "wontfix", "later", "invalid",
    "not a problem", "incomplete", "incomplete description", "abandoned",
    "declined", "rejected", "out of scope", "won't implement", "deferred",
    "obsolete", "out of date", "gone away", "timed out", "low engagement",
    "works as designed", "not a bug", "partially completed",
}

FIXVERSION_FIELDS = {"fix version", "fix version/s", "fixversions", "fix versions",
                     "target version/s", "target version", "target release"}
ESTIMATE_FIELDS = {"story points", "story point estimate", "original estimate",
                   "timeoriginalestimate", "story points estimate"}
EPIC_FIELDS = {"epic link", "parent", "parent link"}

# Fix-version values that are planning BUCKETS, not releases (seen in the pilot
# sample: "Backlog", "LATER", "planned but not scheduled", "2.7 Desired",
# "Needs Triage", "Awaiting Volunteers", "debugging with submitter", ...).
BUCKET_RX = re.compile(
    r"backlog|\blater\b|future|\btbd\b|planned but not|planning bucket|triage|"
    r"uncertain|unscheduled|not planned|awaiting volunteers|parking|deferred|"
    r"debugging with submitter|quarter|desired|^next$|waiting", re.I)

# Converting a sub-task into a standalone issue produces a parent/epic removal
# plus one or more type changes in the same minute: an admin action, not scope.
SUBTASK_TYPES = {"sub-task", "subtask", "sub task", "technical task"}
REVERSIBLE = {"sprint_moved", "re_estimated", "reprioritised", "release_moved",
              "epic_moved", "type_changed"}
ADMIN_TYPES = ["subtask_conversion", "backlog_bucket_move", "release_scheduled",
               "post_closure_change", "self_reverted_correction"]

# FORMAL GATES: fields that record an explicit human acknowledgement, owner or
# risk judgement (found in --inspect). Tracked separately from scope events.
GATE_FIELDS = {
    "cdw pm_ack", "cdw devel_ack", "cdw qa_ack", "cdw docs_ack", "cdw release",
    "pm owner", "rnd owner", "technical risk", "tester",
    "backwards compatibility", "downstream team attention", "documentation changes",
    "backport requested", "reviewer", "reviewers", "approvers", "flags",
}

# Order used to break ties when assigning an issue's primary stratum.
STRATA_ORDER = [
    "release_deferred_to_backlog", "release_removed", "release_moved",
    "requirement_edited_post_commit",
    "rejected_or_deferred", "sprint_moved", "re_estimated", "reprioritised",
    "epic_moved", "epic_scope_changed", "type_changed",
]
SCOPE_EVENT_TYPES = set(STRATA_ORDER)
# Machine-generated comments (CI bots, git hooks, triage bots). Excluded from
# every "discussion" measure; still shown, labelled BOT, in case records.
BOT_RX = re.compile("|".join([
    r"^\s*author:\s*\{\s*u?'",                       # MongoDB git hook
    r"^\s*(?:success|failure|aborted|unstable|fixed):?\s+integrated in",
    r"integrated in (?:hudson|jenkins|build)",
    r"[-+]1 overall",                                     # Hadoop QA / Yetus
    r"here are the results of testing the latest attachment",
    r"this message (?:was|is) automatically generated",
    r"^\s*github user \S+ ",                             # ASF GitHub bot
    r"^\s*commits? [0-9a-f]{40} (?:in|from) ",            # gitbox notice: full 40-char SHA only
    r"^\s*commit [0-9a-f]{40} in \S+'s branch",
    r"pull request #?\d+ (?:was|has been) (?:merged|opened|closed)",
    r"if you would like us to look at this issue, please provide the requested information",
    r"closing due to lack of requested feedback",
    r"^\s*\{color:(?:red|green)\}[-+]1",
    r"has (?:moved|migrated) (?:from jira )?to github issues",          # tracker migration notice
    r"should be resolved in a recent advisory",                          # Red Hat errata robot
    r"was closed in an automatic process",                               # stale-issue robot
]), re.I | re.M)

BULK = "bulk_admin_change"   # same change, same person, >= N issues within 10 minutes
ALL_STRATA = STRATA_ORDER + [BULK]

DEP_LINK = re.compile(r"block|depend|requir|prerequisite", re.I)
SPLIT_LINK = re.compile(r"split|clone|incorporat|supersed|supercede", re.I)

# Lexicons are SAMPLING / READING AIDS ONLY. They flag where to look; they are
# never treated as codes. All coding is done by a human reading the case.
LEX = {
    "approval": re.compile(
        r"(?:\+1\b|\b(?:approv\w*|sign(?:ed)?[- ]?off|agreed|lgtm|consensus|"
        r"accepted|go ahead|ok to (?:merge|commit|proceed)|vote[ds]?)\b)", re.I),
    "scope": re.compile(
        r"\b(?:out of scope|in scope|scope creep|scope|descop\w*|de-scop\w*|"
        r"defer\w*|postpon\w*|punt\w*|next release|future release|later release|"
        r"push(?:ed)? (?:out|back)|not (?:for|in) (?:this|the) release|slipp\w*)\b", re.I),
    "impact": re.compile(
        r"\b(?:impact\w*|risk\w*|regression\w*|breaking change\w*|"
        r"backwards? compat\w*|side[- ]effects?|dependen\w*)\b", re.I),
    "verification": re.compile(
        r"\b(?:verif\w*|validat\w*|acceptance criteria|tested|retest\w*|QA)\b", re.I),
}
ROLE_WORDS = re.compile(
    r"\b(?:product owner|product manager|project lead|tech(?:nical)? lead|"
    r"release manager|committer|maintainer|architect|stakeholder|business analyst|"
    r"customer)\b", re.I)
ROLE_ACR = re.compile(r"\b(?:PO|PMC|BA)\b")  # case-sensitive on purpose

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

CODE_COLUMNS = [
    # A-priori codes for directed content analysis. Align names/definitions with
    # your four sub-questions and justify each from the literature in the codebook.
    "C01_change_trigger",            # who/what initiated the change (user, dev, release pressure, dependency, unclear)
    "C02_change_nature",             # added / removed / deferred / reworded / re-estimated / re-prioritised
    "C03_impact_assessed",           # Y / Partial / N: was impact on scope, effort, other issues discussed?
    "C04_dependency_issue",          # Y/N: a dependency missed or surfaced late
    "C05_rationale_documented",      # Y / Partial / N: is WHY the change happened recorded?
    "C06_decision_maker_identifiable",  # Y/N: can you tell who decided?
    "C07_approval_explicit",         # Y/N: explicit agreement/approval before/after the change
    "C08_verification_after_change", # Y/N: evidence the changed requirement was checked/tested
    "C09_escalation",                # Y/N: escalated to a lead/PMC/release manager
    "C10_accountability_gap",        # Y/N: change with no visible owner or no traceable decision
    "C11_scope_expansion",           # Y/N: requirement grew after commitment (creep)
    "C12_outcome",                   # delivered / deferred / rejected / reopened / unresolved
    "C13_oversight_control_implied", # the control that would have prevented/handled this (framework input)
    "evidence_quote",                # short verbatim excerpt supporting the codes
    "coder_notes",
]


# --------------------------------------------------------------------------- #
# Helpers                                                                     #
# --------------------------------------------------------------------------- #
def ts(v):
    if not v:
        return None
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    s = str(v)
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            pass
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except Exception:
        return None


MASK_RX = re.compile(r"<<\|[^|]*\|([^|]+)\|>>")


def unmask(s):
    """Anonymised values look like '<<|author_key|0e681e81-...|>>'; keep the UUID."""
    m = MASK_RX.search(s)
    return m.group(1) if m else s


def who(u):
    """Return a stable actor id. Works with raw and anonymised user records.
    Always prefers 'key' so reporter, change author and comment author compare
    on the same attribute (the anonymiser gives each attribute its own UUID)."""
    if u is None:
        return ""
    if isinstance(u, str):
        return unmask(u)
    if isinstance(u, dict):
        for k in ("key", "name", "accountId", "_id", "id", "displayName", "emailAddress"):
            v = u.get(k)
            if v and (not isinstance(v, str) or MASK_RX.search(v) or "<<|" not in v):
                return unmask(str(v))
        return ""
    return str(u)


def name_of(v):
    if isinstance(v, dict):
        return str(v.get("name") or v.get("value") or "")
    return str(v or "")


def fld(item):
    return str(item.get("field") or "").strip().lower()


def get_histories(doc):
    cl = doc.get("changelog")
    if isinstance(cl, dict):
        h = cl.get("histories") or []
    elif isinstance(cl, list):
        h = cl
    else:
        h = []
    out = []
    for x in h:
        if isinstance(x, dict):
            out.append((ts(x.get("created")), who(x.get("author")), x.get("items") or []))
    out.sort(key=lambda r: r[0] or EPOCH)
    return out


def get_comments(doc):
    f = doc.get("fields") or {}
    c = f.get("comment")
    if isinstance(c, dict):
        lst = c.get("comments") or []
    elif isinstance(c, list):
        lst = c
    else:
        lst = f.get("comments") or doc.get("comments") or []
    out = []
    for x in lst:
        if isinstance(x, dict):
            body = str(x.get("body") or "")
            out.append((ts(x.get("created")), who(x.get("author")), body, bool(BOT_RX.search(body))))
    out.sort(key=lambda r: r[0] or EPOCH)
    return out


def comment_sig(a, body, t):
    """Same text, same author, same 10-minute slot -> boilerplate if on >= N issues."""
    if not (t and a):
        return None
    return hash((a, " ".join(body.split())[:300], int(t.timestamp() // 600)))


def role_in_issue(actor, reporter, assignee):
    if not actor:
        return "unknown"
    if actor == reporter:
        return "reporter"
    if actor == assignee:
        return "assignee"
    return "other"


# --------------------------------------------------------------------------- #
# Core analysis of one issue                                                  #
# --------------------------------------------------------------------------- #
def event_sig(et, a, d, t):
    """Signature used to detect bulk edits: same change, same actor, same 10-minute slot."""
    if not (t and a):
        return None
    return hash((et, a, d, int(t.timestamp() // 600)))


def clean_events(raw, resolved_at):
    """Separate administrative noise from scope decisions (pilot-sample findings).
    Returns (scope_events, admin_events)."""
    admin = []
    # 1. scheduling and bucket moves are planning admin, not scope change
    keep = []
    for e in raw:
        (admin if e[0] in ("release_scheduled", "backlog_bucket_move") else keep).append(e)
    raw = keep
    # 2. sub-task conversions: type change FROM a sub-task type anchors an episode;
    #    type changes and epic/parent moves by the same actor within 15 min are admin.
    anchors = [(e[1], e[2]) for e in raw if e[0] == "type_changed" and e[1]
               and e[3].split(" -> ")[0].strip().lower() in SUBTASK_TYPES]
    if anchors:
        keep = []
        for e in raw:
            conv = e[0] in ("type_changed", "epic_moved") and e[1] and any(
                e[2] == aa and abs((e[1] - at).total_seconds()) <= 900 for at, aa in anchors)
            (admin if conv else keep).append(("subtask_conversion",) + e[1:] if conv else e)
        raw = keep
    # 3. self-reverted corrections: A->B then B->A by anyone within 60 min
    drop = set()
    for i, e in enumerate(raw):
        if e[0] not in REVERSIBLE or not e[1] or i in drop or " -> " not in e[3]:
            continue
        fr, to = e[3].split(" -> ", 1)
        for j in range(i + 1, len(raw)):
            g = raw[j]
            if j in drop or g[0] != e[0] or not g[1]:
                continue
            if (g[1] - e[1]).total_seconds() > 3600:
                break
            if g[3] == f"{to} -> {fr}":
                drop.update((i, j))
                break
    admin += [("self_reverted_correction",) + raw[i][1:] for i in sorted(drop)]
    raw = [e for i, e in enumerate(raw) if i not in drop]
    # 4. changes made > 1 day after final resolution are housekeeping
    if resolved_at:
        keep = []
        for e in raw:
            post = (e[1] and e[1] > resolved_at + timedelta(days=1)
                    and e[0] != "rejected_or_deferred")
            (admin if post else keep).append(("post_closure_change",) + e[1:] if post else e)
        raw = keep
    return raw, admin


def analyse(doc, repo, window_h, min_comments):
    """Per-issue indicators. Event-level aggregates are filled in by finalize()
    once bulk edits are known across the whole repository."""
    f = doc.get("fields") or {}
    reporter = who(f.get("reporter")) or who(f.get("creator"))
    assignee = who(f.get("assignee"))
    hist = get_histories(doc)
    comments = get_comments(doc)

    # Commitment point = first move into a WORK status (not pre-work, not terminal).
    work_started = None
    for t, _a, items in hist:
        for it in items:
            if fld(it) == "status":
                to = str(it.get("toString") or "").strip().lower()
                if to and to not in OPEN_STATES and to not in TERMINAL_STATES:
                    work_started = t
                    break
        if work_started:
            break

    raw, gates, reopened, pre_refine = [], [], 0, 0
    for t, a, items in hist:
        removed, added = [], []
        for it in items:
            fl = fld(it)
            fr = str(it.get("fromString") or "").strip()
            to = str(it.get("toString") or "").strip()
            if fl in FIXVERSION_FIELDS:
                if fr and not to:
                    removed.append(fr)
                elif to and not fr:
                    added.append(to)
                elif fr and to and fr != to:
                    removed.append(fr)
                    added.append(to)
            elif fl == "sprint":
                if fr and to != fr:
                    raw.append(("sprint_moved", t, a, f"{fr} -> {to or '(none)'}"))
            elif fl in ("description", "summary"):
                if work_started and t and t > work_started:
                    raw.append(("requirement_edited_post_commit", t, a, fl))
                else:
                    pre_refine += 1
            elif fl in ESTIMATE_FIELDS:
                if fr and fr != to:
                    raw.append(("re_estimated", t, a, f"{fr} -> {to or '(none)'}"))
            elif fl == "priority":
                if fr and fr != to:
                    raw.append(("reprioritised", t, a, f"{fr} -> {to}"))
            elif fl in EPIC_FIELDS:
                if fr and fr != to:
                    raw.append(("epic_moved", t, a, f"{fr} -> {to or '(none)'}"))
            elif fl == "epic child":
                if work_started and t and t > work_started and fr != to:
                    raw.append(("epic_scope_changed", t, a,
                                f"child {'added: ' + to if to else 'removed: ' + fr}"))
            elif fl == "issuetype":
                if fr and fr != to:
                    raw.append(("type_changed", t, a, f"{fr} -> {to}"))
            elif fl == "status":
                if to.lower() == "reopened":
                    reopened += 1
            elif fl == "resolution":
                if to.lower() in REJECT_RES:
                    raw.append(("rejected_or_deferred", t, a, to))
            elif fl in GATE_FIELDS:
                gates.append((fl, t, a, f"{fr or '(none)'} -> {to or '(none)'}"))
        if removed or added:
            d = f"{', '.join(removed) or '(none)'} -> {', '.join(added) or '(none)'}"
            r_real = [v for v in removed if not BUCKET_RX.search(v)]
            a_real = [v for v in added if not BUCKET_RX.search(v)]
            a_bucket = [v for v in added if BUCKET_RX.search(v)]
            if r_real and a_real:
                raw.append(("release_moved", t, a, d))
            elif r_real and a_bucket:
                raw.append(("release_deferred_to_backlog", t, a, d))
            elif r_real:
                raw.append(("release_removed", t, a, d))
            elif removed and a_real:          # bucket -> real release: scheduling
                raw.append(("release_scheduled", t, a, d))
            elif removed:                     # bucket -> bucket / bucket removed
                raw.append(("backlog_bucket_move", t, a, d))

    resolved_at = ts(f.get("resolutiondate"))
    raw, admin = clean_events(raw, resolved_at)

    # Oversight traces around each event.
    human = [c for c in comments if not c[3]]
    htimes = [c[0] for c in human if c[0]]
    hsigs = [comment_sig(c[1], c[2], c[0]) for c in human if c[0]]
    win = timedelta(hours=window_h)
    events = []
    for et, t, a, d in raw:
        csigs = ()
        if t and htimes:
            lo = bisect.bisect_left(htimes, t - win)
            hi = bisect.bisect_right(htimes, t + win)
            csigs = tuple(x for x in hsigs[lo:hi] if x is not None)
        rat = int(bool(csigs))
        known = int(bool(a and reporter))
        nonrep = int(known and a != reporter)
        events.append((et, t, a, d, rat, known, nonrep, event_sig(et, a, d, t), csigs))
    admin_counts = Counter(x[0] for x in admin)

    lex = Counter()
    role_hits = 0
    for _t, _a, body, _bot in human:
        for k, rx in LEX.items():
            if rx.search(body):
                lex[k] += 1
        if ROLE_WORDS.search(body) or ROLE_ACR.search(body):
            role_hits += 1

    links = f.get("issuelinks") or []
    dep = split = 0
    for l in links:
        lt = (l.get("type") or {}) if isinstance(l, dict) else {}
        txt = " ".join(str(lt.get(k) or "") for k in ("name", "inward", "outward"))
        dep += bool(DEP_LINK.search(txt))
        split += bool(SPLIT_LINK.search(txt))

    created = ts(f.get("created"))
    resolved = ts(f.get("resolutiondate"))
    row = {
        "repo": repo,
        "key": doc.get("key", ""),
        "project": name_of((f.get("project") or {}).get("key") if isinstance(f.get("project"), dict) else f.get("project")),
        "issue_type": name_of(f.get("issuetype")),
        "status": name_of(f.get("status")),
        "resolution": name_of(f.get("resolution")),
        "priority": name_of(f.get("priority")),
        "created": created.date().isoformat() if created else "",
        "resolved": resolved.date().isoformat() if resolved else "",
        "summary": str(f.get("summary") or "")[:200].replace("\n", " "),
        "desc_chars": len(str(f.get("description") or "")),
        "n_comments": len(human),
        "n_bot_comments": len(comments) - len(human),
        "n_comment_authors": len({c[1] for c in human if c[1]}),
        "n_histories": len(hist),
        "committed": int(work_started is not None),
        "pre_commit_refinements": pre_refine,
        "formal_gate_changes": len(gates),
        # A gate only counts as oversight if it was SET (non-empty) before closure.
        "formal_gate_set_pre_closure": sum(
            1 for g in gates if not g[3].endswith("-> (none)")
            and (resolved_at is None or (g[1] and g[1] <= resolved_at))),
        "gate_changes_post_closure": sum(
            1 for g in gates if resolved_at and g[1] and g[1] > resolved_at + timedelta(days=1)),
        "gate_fields_used": "|".join(sorted({g[0] for g in gates})),
        **{f"admin_{k}": admin_counts.get(k, 0) for k in ADMIN_TYPES},
        "reopened": reopened,
        "dependency_links": dep,
        "split_or_clone_links": split,
        "comments_approval_lang": lex["approval"],
        "comments_scope_lang": lex["scope"],
        "comments_impact_lang": lex["impact"],
        "comments_verification_lang": lex["verification"],
        "comments_role_mention": role_hits,
        "_ev": [(e[0], e[7], e[8], e[5], e[6],
                 e[1].timestamp() if e[1] else 0.0, hash(e[2])) for e in events],
    }
    return row, events, gates, comments, work_started, reporter, assignee, admin


def finalize(row, bulk_counter, bulk_min, min_comments, comment_counter=None):
    """Split events into individual decisions vs bulk administrative changes, and
    count an event as discussed only if a human, non-boilerplate comment is in window."""
    comment_counter = comment_counter or {}
    ev = row.pop("_ev")

    def is_bulk(e):
        return e[1] is not None and bulk_counter.get(e[1], 0) >= bulk_min

    def discussed(e):
        return any(comment_counter.get(cs, 0) < bulk_min for cs in e[2])

    ev = [(e[0], e[1], int(discussed(e)), e[3], e[4], int(bool(e[2]) and not discussed(e)),
           e[5], e[6]) for e in ev]
    ind = [e for e in ev if not is_bulk(e)]
    blk = [e for e in ev if is_bulk(e)]
    c = Counter(e[0] for e in ind)
    rat = sum(e[2] for e in ind)
    row["events_only_boilerplate_comment"] = sum(e[5] for e in ev)
    row.update({
        "n_scope_events": len(ind),
        **{f"ev_{k}": c.get(k, 0) for k in STRATA_ORDER},
        f"ev_{BULK}": len(blk),
        "events_with_comment_in_window": rat,
        "events_actor_known": sum(e[3] for e in ind),
        "events_by_non_reporter": sum(e[4] for e in ind),
        "bulk_events_with_comment_in_window": sum(e[2] for e in blk),
    })
    if c:
        row["primary_stratum"] = sorted(c, key=lambda k: (-c[k], STRATA_ORDER.index(k)))[0]
    else:
        row["primary_stratum"] = BULK if blk else ""
    row["info_rich"] = int(bool(ind or blk) and row["n_comments"] >= min_comments)
    # Change EPISODES: consecutive individual events by the same actor within 60 min
    # count as one decision (pilot showed one edit session = many changelog rows).
    eps, last = [], None
    for e in sorted(ind, key=lambda x: x[6]):
        if last and e[7] == last[7] and e[6] - last[6] <= 3600:
            eps[-1].append(e)
        else:
            eps.append([e])
        last = e
    ep_rat = sum(1 for ep in eps if any(x[2] for x in ep))
    row["n_scope_episodes"] = len(eps)
    row["episodes_with_comment_in_window"] = ep_rat
    row["deviant_undocumented"] = int(len(eps) >= 3 and ep_rat == 0)
    return row


# --------------------------------------------------------------------------- #
# Sampling                                                                    #
# --------------------------------------------------------------------------- #
def draw_sample(rows, repos, per_repo, deviant_share, seed, exclude=frozenset()):
    rng = random.Random(seed)
    sample = []
    log = []
    for repo in repos:
        pool = [r for r in rows if r["repo"] == repo and r["info_rich"] and r["key"] not in exclude]
        rng.shuffle(pool)
        picked, used = [], set()
        n_dev = round(per_repo * deviant_share)
        for r in pool:
            if len(picked) >= n_dev:
                break
            if r["deviant_undocumented"]:
                picked.append({**r, "sample_reason": "deviant: >=3 scope changes, no discussion in window"})
                used.add(r["key"])
        by_stratum = defaultdict(list)
        for r in pool:
            if r["key"] not in used:
                by_stratum[r["primary_stratum"]].append(r)
        strata = [s for s in ALL_STRATA if by_stratum[s]]
        while len(picked) < per_repo and any(by_stratum[s] for s in strata):
            for s in strata:
                if len(picked) >= per_repo:
                    break
                if by_stratum[s]:
                    r = by_stratum[s].pop()
                    picked.append({**r, "sample_reason": f"stratum: {s}"})
        sample.extend(picked)
        c = Counter(p["sample_reason"] for p in picked)
        log.append(f"  {repo}: pool={len(pool)} picked={len(picked)} -> " +
                   "; ".join(f"{k} x{v}" for k, v in sorted(c.items())))
    return sample, log


# --------------------------------------------------------------------------- #
# Outputs                                                                     #
# --------------------------------------------------------------------------- #
def pct(a, b):
    return round(100.0 * a / b, 1) if b else ""


def summarise(rows, repos):
    out = []
    for repo in repos + ["ALL"]:
        rs = rows if repo == "ALL" else [r for r in rows if r["repo"] == repo]
        if not rs:
            continue
        with_ev = [r for r in rs if r["n_scope_events"]]
        tot_ev = sum(r["n_scope_events"] for r in rs)
        rat = sum(r["events_with_comment_in_window"] for r in rs)
        known = sum(r["events_actor_known"] for r in rs)
        nonrep = sum(r["events_by_non_reporter"] for r in rs)
        blk = sum(r[f"ev_{BULK}"] for r in rs)
        blk_rat = sum(r["bulk_events_with_comment_in_window"] for r in rs)
        years = [r["created"][:4] for r in rs if r["created"] and "1995" <= r["created"][:4] <= "2030"]
        n_ep = sum(r["n_scope_episodes"] for r in rs)
        ep_rat = sum(r["episodes_with_comment_in_window"] for r in rs)
        row = {
            "repo": repo,
            "requirement_type_issues": len(rs),
            "years": f"{min(years)}-{max(years)}" if years else "",
            "issues_with_scope_change": len(with_ev),
            "pct_issues_with_scope_change": pct(len(with_ev), len(rs)),
            "total_scope_events": tot_ev,
            **{f"events_{k}": sum(r[f"ev_{k}"] for r in rs) for k in STRATA_ORDER},
            "pct_events_with_discussion_in_window": pct(rat, tot_ev),
            "pct_events_UNDOCUMENTED": pct(tot_ev - rat, tot_ev),
            "total_scope_episodes": n_ep,
            "pct_episodes_UNDOCUMENTED": pct(n_ep - ep_rat, n_ep),
            **{f"admin_{k}": sum(r[f"admin_{k}"] for r in rs) for k in ADMIN_TYPES},
            "pct_comments_from_bots": pct(sum(r["n_bot_comments"] for r in rs),
                                          sum(r["n_bot_comments"] + r["n_comments"] for r in rs)),
            "events_whose_only_comment_was_boilerplate": sum(r["events_only_boilerplate_comment"] for r in rs),
            "bulk_admin_events": blk,
            "pct_bulk_of_all_events": pct(blk, blk + tot_ev),
            "pct_bulk_events_UNDOCUMENTED": pct(blk - blk_rat, blk),
            "issues_with_formal_gate": sum(1 for r in rs if r["formal_gate_changes"]),
            "pct_changed_issues_with_formal_gate": pct(sum(1 for r in with_ev if r["formal_gate_changes"]), len(with_ev)),
            "pct_changed_issues_gate_set_pre_closure": pct(sum(1 for r in with_ev if r["formal_gate_set_pre_closure"]), len(with_ev)),
            "issues_with_gate_changes_post_closure": sum(1 for r in rs if r["gate_changes_post_closure"]),
            "pct_events_by_non_reporter": pct(nonrep, known),
            "pct_changed_issues_reopened": pct(sum(1 for r in with_ev if r["reopened"]), len(with_ev)),
            "pct_changed_issues_with_dependency_links": pct(sum(1 for r in with_ev if r["dependency_links"]), len(with_ev)),
            "pct_changed_issues_with_approval_language": pct(sum(1 for r in with_ev if r["comments_approval_lang"]), len(with_ev)),
            "median_comments_changed_issues": statistics.median([r["n_comments"] for r in with_ev]) if with_ev else "",
            "info_rich_pool": sum(r["info_rich"] for r in rs),
        }
        out.append(row)
    return out


def write_csv(path, rows, fields=None):
    if not rows:
        path.write_text("")
        return
    fields = fields or list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def case_record(doc, repo, window_h, min_comments, reason, max_comments, max_chars,
                bulk_counter, bulk_min, comment_counter):
    row, events, gates, comments, work_started, reporter, assignee, admin = analyse(
        doc, repo, window_h, min_comments)
    f = doc.get("fields") or {}
    timeline = []
    for et, t, a, d, _rat, _k, _n, sig, _cs in events:
        n_bulk = bulk_counter.get(sig, 0) if sig is not None else 0
        timeline.append({"time": t.isoformat() if t else "", "kind": "CHANGE", "type": et,
                         "actor_role": role_in_issue(a, reporter, assignee), "actor": a[:8],
                         "detail": d, "bulk_issues": n_bulk if n_bulk >= bulk_min else 0})
    for et, t, a, d in admin:
        timeline.append({"time": t.isoformat() if t else "", "kind": "ADMIN", "type": et,
                         "actor_role": role_in_issue(a, reporter, assignee), "actor": a[:8],
                         "detail": d})
    for g, t, a, d in gates:
        timeline.append({"time": t.isoformat() if t else "", "kind": "GATE", "type": g,
                         "actor_role": role_in_issue(a, reporter, assignee), "actor": a[:8],
                         "detail": d})
    for t, a, body, bot in comments[:max_comments]:
        cs = comment_sig(a, body, t)
        n_same = comment_counter.get(cs, 0) if cs is not None else 0
        timeline.append({"time": t.isoformat() if t else "", "kind": "BOT" if bot else "COMMENT",
                         "actor_role": role_in_issue(a, reporter, assignee),
                         "actor": a[:8], "text": body[:150 if bot else max_chars],
                         "boilerplate_issues": n_same if n_same >= bulk_min else 0})
    if work_started:
        timeline.append({"time": work_started.isoformat(), "kind": "MILESTONE",
                         "type": "work_started (commitment point)"})
    timeline.sort(key=lambda e: e["time"])
    return {
        "repo": repo, "key": row["key"], "sample_reason": reason,
        "summary": str(f.get("summary") or ""), "issue_type": row["issue_type"],
        "status": row["status"], "resolution": row["resolution"],
        "created": row["created"], "resolved": row["resolved"],
        "description": str(f.get("description") or "")[:max_chars * 2],
        "comments_truncated": max(0, len(comments) - max_comments),
        "timeline": timeline,
    }


def case_md(c):
    lines = [f"## {c['key']}  ({c['repo']})", "",
             f"*Sample reason:* {c['sample_reason']}  ",
             f"*Type:* {c['issue_type']} | *Status:* {c['status']} | *Resolution:* {c['resolution'] or '-'} | "
             f"*Created:* {c['created']} | *Resolved:* {c['resolved'] or '-'}", "",
             f"**Summary:** {c['summary']}", "", "**Description:**", "",
             "> " + (c["description"].strip().replace("\n", "\n> ") or "(none)"), "",
             "**Timeline:**", ""]
    for e in c["timeline"]:
        day = e["time"][:16].replace("T", " ")
        if e["kind"] == "CHANGE":
            bulk = f" _(BULK: same change applied to {e['bulk_issues']} issues within 10 min)_" if e["bulk_issues"] else ""
            lines.append(f"- `{day}` **CHANGE [{e['type']}]** by {e['actor_role']} ({e['actor']}): {e['detail']}{bulk}")
        elif e["kind"] == "ADMIN":
            lines.append(f"- `{day}` _admin [{e['type']}] by {e['actor_role']} ({e['actor']}): "
                         f"{e['detail']} (excluded from measures)_")
        elif e["kind"] == "GATE":
            lines.append(f"- `{day}` **GATE [{e['type']}]** by {e['actor_role']} ({e['actor']}): {e['detail']}")
        elif e["kind"] == "MILESTONE":
            lines.append(f"- `{day}` --- {e['type']} ---")
        else:
            txt = e["text"].strip().replace("\n", " ")
            tag = "BOT COMMENT (excluded from measures)" if e["kind"] == "BOT" else "COMMENT"
            bp = (f" _(BOILERPLATE: same text posted on {e['boilerplate_issues']} issues)_"
                  if e.get("boilerplate_issues") else "")
            lines.append(f"- `{day}` {tag} by {e['actor_role']} ({e['actor']}): {txt}{bp}")
    if c["comments_truncated"]:
        lines.append(f"- ... {c['comments_truncated']} further comments not shown")
    lines += ["", "---", ""]
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# Mongo plumbing                                                              #
# --------------------------------------------------------------------------- #
PROJECTION = {
    "key": 1, "changelog": 1, "comments": 1,
    **{f"fields.{k}": 1 for k in (
        "summary", "description", "issuetype", "status", "resolution", "priority",
        "created", "resolutiondate", "reporter", "creator", "assignee", "project",
        "comment", "comments", "issuelinks", "fixVersions")},
}


def find_db(client, wanted):
    if wanted:
        return client[wanted]
    for name in client.list_database_names():
        if name in ("admin", "local", "config"):
            continue
        cols = {c.lower() for c in client[name].list_collection_names()}
        if "apache" in cols or "redhat" in cols:
            return client[name]
    sys.exit("Could not find the Jira database. Run with --inspect and pass --db <name>.")


def resolve_collections(db, repos):
    actual = {c.lower(): c for c in db.list_collection_names()}
    found, missing = [], []
    for r in repos:
        (found if r.lower() in actual else missing).append(actual.get(r.lower(), r))
    if missing:
        print(f"WARNING: collections not found and skipped: {missing}. Available: {sorted(actual.values())}")
    return found


def req_filter(include_suggestions=False):
    types = REQ_TYPES + (SUGGESTION_TYPES if include_suggestions else [])
    rx = "^(" + "|".join(re.escape(t) for t in types) + ")$"
    return {"fields.issuetype.name": {"$regex": rx, "$options": "i"}}


def inspect(client, db_name, repos, n_sample=3000):
    """Diagnostic report. Checks every structural assumption the full run depends on."""
    print("Databases:", client.list_database_names())
    db = find_db(client, db_name)
    print(f"Using database: {db.name}")
    for repo in resolve_collections(db, repos):
        col = db[repo]
        print(f"\n===== {repo}  (~{col.estimated_document_count():,} docs; "
              f"random sample of {n_sample:,} requirement-type issues) =====")
        docs = list(col.aggregate([{"$match": req_filter()},
                                   {"$sample": {"size": n_sample}},
                                   {"$project": PROJECTION}], allowDiskUse=True))
        if not docs:
            print("  NO requirement-type issues found -> issue type names differ; see below")
            types = col.aggregate([{"$sample": {"size": 20000}},
                                   {"$group": {"_id": "$fields.issuetype.name", "n": {"$sum": 1}}},
                                   {"$sort": {"n": -1}}, {"$limit": 25}])
            print("  Issue types seen:", [(t["_id"], t["n"]) for t in types])
            continue
        types = Counter(name_of((d.get("fields") or {}).get("issuetype")) for d in docs)
        print("  Issue types in sample:", types.most_common())
        # Where do comments live?
        loc = Counter()
        n_com = []
        for d in docs:
            f = d.get("fields") or {}
            if isinstance(f.get("comment"), dict):
                loc["fields.comment.comments"] += 1
            elif isinstance(f.get("comment"), list):
                loc["fields.comment (list)"] += 1
            if f.get("comments"):
                loc["fields.comments"] += 1
            if d.get("comments"):
                loc["comments (top level)"] += 1
            n_com.append(sum(1 for c in get_comments(d) if not c[3]))
        print("  Comment container found in:", dict(loc) or "NONE")
        allc = [c for d in docs for c in get_comments(d)]
        bots = [c for c in allc if c[3]]
        print(f"  Bot comments: {len(bots)}/{len(allc)} ({pct(len(bots), len(allc))}%) | examples: "
              f"{[b[2][:60] for b in bots[:3]]}")
        print(f"  Issues with >=1 HUMAN comment: {sum(1 for x in n_com if x)}/{len(docs)}  "
              f"| median comments: {statistics.median(n_com)}")
        ex = next((d for d in docs if get_comments(d)), None)
        if ex:
            c = get_comments(ex)[0]
            print(f"  Example comment: {ex.get('key')} | {c[0]} | author={c[1][:13]} | {c[2][:80]!r}")
        # Changelog field names actually used (checks Fix Version / Sprint / Story Points naming)
        fc = Counter(fld(it) for d in docs for _t, _a, items in get_histories(d) for it in items)
        print("  Changelog fields (top 30):", fc.most_common(30))
        statuses = Counter(str(it.get("toString") or "").strip().lower()
                           for d in docs for _t, _a, items in get_histories(d)
                           for it in items if fld(it) == "status")
        print("  Status values moved INTO (top 20):", statuses.most_common(20))
        res = Counter(name_of((d.get("fields") or {}).get("resolution")) for d in docs)
        print("  Resolutions:", res.most_common(15))
        # Do actor ids line up between reporter, changelog authors and comment authors?
        rep = {who((d.get("fields") or {}).get("reporter")) for d in docs} - {""}
        chg = {a for d in docs for _t, a, _i in get_histories(d)} - {""}
        com = {c[1] for d in docs for c in get_comments(d)} - {""}
        print(f"  Distinct actors: reporters={len(rep)} changers={len(chg)} commenters={len(com)} "
              f"| reporter∩changer={len(rep & chg)} reporter∩commenter={len(rep & com)}")
        print("  Example actor id:", next(iter(rep), None))
        rows = [finalize(analyse(d, repo, 72, 3)[0], {}, 10, 3) for d in docs]
        print(f"  Dry-run indicators: with scope change={sum(1 for r in rows if r['n_scope_events'])}, "
              f"info-rich={sum(r['info_rich'] for r in rows)}, "
              f"deviant={sum(r['deviant_undocumented'] for r in rows)} (of {len(rows)})")


# --------------------------------------------------------------------------- #
def main(argv=None, client=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--uri", default="mongodb://localhost:27017")
    ap.add_argument("--db", default=None, help="database name (auto-detected if omitted)")
    ap.add_argument("--repos", nargs="+", default=DEFAULT_REPOS)
    ap.add_argument("--per-repo", type=int, default=40, help="cases sampled per repository")
    ap.add_argument("--deviant-share", type=float, default=0.2)
    ap.add_argument("--window-hours", type=int, default=72, help="+/- window for 'discussion around a change'")
    ap.add_argument("--min-comments", type=int, default=3)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--limit", type=int, default=0, help="max issues per repo (test runs)")
    ap.add_argument("--max-comments", type=int, default=40)
    ap.add_argument("--max-chars", type=int, default=1500)
    ap.add_argument("--out", default="jira_analysis")
    ap.add_argument("--inspect", action="store_true")
    ap.add_argument("--exclude", default=None,
                    help="CSV with a 'key' column (e.g. the pilot coding sheet); those issues are never sampled")
    ap.add_argument("--include-suggestions", action="store_true",
                    help="also include public 'Suggestion'/'Wish' intake tickets")
    ap.add_argument("--bulk-min", type=int, default=10,
                    help="same change by same person on >= N issues within 10 min = bulk admin change")
    a = ap.parse_args(argv)

    if client is None:
        from pymongo import MongoClient
        client = MongoClient(a.uri)
    if a.inspect:
        inspect(client, a.db, a.repos)
        return

    db = find_db(client, a.db)
    repos = resolve_collections(db, a.repos)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    rows = []
    bulk_counter = Counter()
    comment_counter = Counter()
    for repo in repos:
        cur = db[repo].find(req_filter(a.include_suggestions), PROJECTION, no_cursor_timeout=False)
        if a.limit:
            cur = cur.limit(a.limit)
        n = 0
        for doc in cur:
            row = analyse(doc, repo, a.window_hours, a.min_comments)[0]
            bulk_counter.update({e[1] for e in row["_ev"] if e[1] is not None})
            comment_counter.update({cs for e in row["_ev"] for cs in e[2]})
            rows.append(row)
            n += 1
            if n % 20000 == 0:
                print(f"  {repo}: {n:,} issues processed", flush=True)
        print(f"{repo}: {n:,} requirement-type issues")
    for r in rows:
        finalize(r, bulk_counter, a.bulk_min, a.min_comments, comment_counter)

    if not rows:
        sys.exit("No requirement-type issues found. Run --inspect to check issue type names.")
    if not any(r["n_comments"] for r in rows):
        print("WARNING: no comments detected anywhere. Run --inspect and send me the output.")

    write_csv(out / "1_population_summary.csv", summarise(rows, repos))
    write_csv(out / "2_candidate_issues.csv", rows)

    exclude = frozenset()
    if a.exclude:
        with open(a.exclude, newline="", encoding="utf-8") as fh:
            exclude = frozenset(r["key"] for r in csv.DictReader(fh) if r.get("key"))
        print(f"Excluding {len(exclude)} previously sampled (pilot) issues")
    sample, slog = draw_sample(rows, repos, a.per_repo, a.deviant_share, a.seed, exclude)
    sample_cols = ["repo", "key", "sample_reason", "issue_type", "status", "resolution", "created",
                   "summary", "n_scope_events", "n_scope_episodes", "primary_stratum",
                   "events_with_comment_in_window",
                   "n_comments", "n_comment_authors"]
    write_csv(out / "3_sample_coding_sheet.csv",
              [{**{k: s[k] for k in sample_cols}, **{c: "" for c in CODE_COLUMNS}} for s in sample],
              sample_cols + CODE_COLUMNS)

    by_repo = defaultdict(dict)
    for s in sample:
        by_repo[s["repo"]][s["key"]] = s["sample_reason"]
    cases = []
    for repo, keymap in by_repo.items():
        for doc in db[repo].find({"key": {"$in": list(keymap)}}, PROJECTION):
            cases.append(case_record(doc, repo, a.window_hours, a.min_comments,
                                     keymap[doc["key"]], a.max_comments, a.max_chars,
                                     bulk_counter, a.bulk_min, comment_counter))
    cases.sort(key=lambda c: (c["repo"], c["key"]))
    with (out / "4_sample_cases.jsonl").open("w", encoding="utf-8") as fh:
        for c in cases:
            fh.write(json.dumps(c, ensure_ascii=False) + "\n")
    (out / "4_sample_cases.md").write_text(
        "# Sampled cases - Public Jira Dataset\n\n" + "\n".join(case_md(c) for c in cases), encoding="utf-8")

    log = [
        f"Run: {datetime.now().isoformat(timespec='seconds')}  database={db.name}  seed={a.seed}",
        f"Repositories: {repos}",
        f"Population: requirement-type issues, issuetype in "
        f"{REQ_TYPES + (SUGGESTION_TYPES if a.include_suggestions else [])}",
        f"Issues analysed: {len(rows):,}",
        f"Scope-change event types: {STRATA_ORDER}",
        "Commitment point: first status change into a WORK state "
        "(not in OPEN_STATES, not in TERMINAL_STATES); issues never entering one are 'uncommitted'",
        f"Bulk administrative change: identical change by the same actor on >= {a.bulk_min} "
        "requirement-type issues within one 10-minute slot (counted within repo; bugs not counted, "
        "so bulk size is a lower bound). Reported and sampled separately from individual decisions.",
        f"Formal gate fields tracked: {sorted(GATE_FIELDS)}",
        "Bot comments (CI, git hooks, triage bots; pattern list BOT_RX) excluded from all discussion "
        "measures. 'Discussed' = >=1 human comment in window whose identical text (same author, "
        f"10-min slot) does not appear on >= {a.bulk_min} issues (boilerplate is not rationale).",
        f"Discussion window around a change: +/- {a.window_hours} h",
        f"Information-rich: >=1 scope-change event AND >= {a.min_comments} comments",
        "Deviant (undocumented) case: >=3 scope-change EPISODES AND no human comment in any window",
        "Change episode: consecutive individual scope events by the same actor within 60 min",
        "Excluded as admin (counted separately): fix-version bucket moves (BUCKET_RX), bucket->release "
        "scheduling, sub-task conversions, changes reverted within 60 min, changes >1 day after final "
        "resolution (except rejection)",
        f"Sampling: {a.per_repo} per repo, {int(a.deviant_share*100)}% deviant cases, rest "
        "round-robin across primary strata, random within stratum (seeded)",
        f"Excluded from sampling (pilot): {len(exclude)} issues from {a.exclude or '-'}",
        f"Sample size: {len(sample)}",
        *slog,
    ]
    (out / "5_sampling_log.txt").write_text("\n".join(log), encoding="utf-8")
    print("\n".join(log))
    print(f"\nDone. Files in: {out.resolve()}")


if __name__ == "__main__":
    main()
