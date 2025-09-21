#!/usr/bin/env python3
"""
LawWatch — A monolithic Flask app to find newly passed/effective laws (federal + state-capable),
dedupe results, and manage everything from a web UI.

This is the fixed/full `app.py` that addresses threading/session issues:
- Background worker runs inside `app.app_context()` so DB session is available.
- `RunLog` is created in the request thread, but the worker re-loads it by ID
  inside the worker's app-context/session to avoid cross-thread ORM object reuse.
- `record_log` will always fetch a fresh `RunLog` instance using the current session
  when provided a RunLog or run_id, preventing "expired object" and concurrent session
  loading problems.
- `now_utc()` used throughout; removed deprecated `datetime.utcnow()` usage.
- Ensures RUN_LOCK is always released even if worker crashes.
"""

import os
import sys
import json
import time
import csv
import hashlib
import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, List, Optional, Tuple

import requests
from flask import (
    Flask, render_template, request, redirect, url_for, flash,
    send_file, Response, jsonify
)
from flask_sqlalchemy import SQLAlchemy
from sqlalchemy import func, UniqueConstraint
from sqlalchemy.exc import IntegrityError
from werkzeug.middleware.proxy_fix import ProxyFix

# Optional parsers
try:
    import feedparser  # for RSS/Atom
except Exception:
    feedparser = None

try:
    from bs4 import BeautifulSoup  # for Custom HTML selectors
except Exception:
    BeautifulSoup = None


# ─────────────────────────────────────────────────────────────────────────────
# Utilities (define BEFORE models so defaults can use now_utc)
# ─────────────────────────────────────────────────────────────────────────────

def now_utc() -> datetime:
    """Return a naive UTC datetime (safe for SQLite) without using deprecated utcnow()."""
    return datetime.now(timezone.utc).replace(tzinfo=None)

def as_dt(val: Optional[str]) -> Optional[datetime]:
    """Parse YYYY-MM-DD or ISO8601; return naive UTC datetime or None."""
    if not val:
        return None
    try:
        if isinstance(val, datetime):
            return val.replace(tzinfo=None)
        s = str(val).strip()
        if len(s) == 10 and s[4] == "-" and s[7] == "-":
            return datetime.strptime(s, "%Y-%m-%d")
        # try ISO 8601
        try:
            return datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None)
        except Exception:
            pass
        return None
    except Exception:
        return None

def sha256_s(s: str) -> str:
    import hashlib as _hashlib
    return _hashlib.sha256(s.encode("utf-8", errors="ignore")).hexdigest()

def safe_json(obj: Any) -> str:
    try:
        return json.dumps(obj, ensure_ascii=False, indent=2, default=str)
    except Exception:
        return "{}"


# ─────────────────────────────────────────────────────────────────────────────
# Config & App
# ─────────────────────────────────────────────────────────────────────────────

APP_NAME = "LawWatch"
DEFAULT_DB = "sqlite:///lawwatch.db"

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1)

# Security/basic
app.secret_key = os.environ.get("SECRET_KEY", "dev-secret-key-change-me")

# Database
app.config["SQLALCHEMY_DATABASE_URI"] = os.environ.get("DATABASE_URL", DEFAULT_DB)
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
# Optional: a basic engine option to reduce connection issues if you later move off SQLite
app.config.setdefault("SQLALCHEMY_ENGINE_OPTIONS", {"pool_pre_ping": True})

db = SQLAlchemy(app)

# Logging
LOG = logging.getLogger(APP_NAME)
LOG.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s: %(message)s"))
LOG.addHandler(handler)

# A simple in-process job lock
RUN_LOCK = threading.Lock()


# ─────────────────────────────────────────────────────────────────────────────
# DB Models
# ─────────────────────────────────────────────────────────────────────────────

class Setting(db.Model):
    __tablename__ = "settings"
    key = db.Column(db.String(64), primary_key=True)
    value = db.Column(db.Text, nullable=False)

    @staticmethod
    def get(key: str, default: Optional[str] = None) -> Optional[str]:
        s = db.session.get(Setting, key)
        return s.value if s else default

    @staticmethod
    def set(key: str, value: str) -> None:
        s = db.session.get(Setting, key)
        if s:
            s.value = value
        else:
            s = Setting(key=key, value=value)
            db.session.add(s)
        db.session.commit()


class Source(db.Model):
    __tablename__ = "sources"
    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(200), nullable=False)
    provider = db.Column(db.String(50), nullable=False)  # 'federalregister', 'congress', 'govinfo', 'rss', 'custom_html'
    url = db.Column(db.String(2000), nullable=False)
    jurisdiction = db.Column(db.String(120), default="USA")  # e.g. USA, CA, NY, etc.
    enabled = db.Column(db.Boolean, default=True)
    config_json = db.Column(db.Text, default="{}")  # provider-specific settings (JSON string)
    last_run_at = db.Column(db.DateTime, nullable=True)
    last_status = db.Column(db.String(40), default="never")  # 'ok', 'error', 'never'

    def config(self) -> Dict[str, Any]:
        try:
            return json.loads(self.config_json or "{}")
        except Exception:
            return {}

    def set_config(self, data: Dict[str, Any]):
        self.config_json = json.dumps(data or {}, ensure_ascii=False)


class Item(db.Model):
    __tablename__ = "items"
    id = db.Column(db.Integer, primary_key=True)

    source_id = db.Column(db.Integer, db.ForeignKey("sources.id"), index=True, nullable=False)
    source = db.relationship("Source", backref=db.backref("items", lazy=True))

    # Core fields
    title = db.Column(db.String(2000), nullable=False)
    summary = db.Column(db.Text, nullable=True)
    text = db.Column(db.Text, nullable=True)
    url = db.Column(db.String(2000), nullable=False)

    jurisdiction = db.Column(db.String(120), default="USA")
    status = db.Column(db.String(40), default="unknown")  # e.g. 'passed','effective','proposed','unknown'

    passed_date = db.Column(db.DateTime, nullable=True)
    effective_date = db.Column(db.DateTime, nullable=True)

    external_id = db.Column(db.String(512), nullable=True)  # API-provided id, citation, etc.
    raw_json = db.Column(db.Text, nullable=True)            # Keep original payload for debugging/export

    # dedupe
    fingerprint = db.Column(db.String(64), nullable=False, index=True, unique=True)

    reviewed = db.Column(db.Boolean, default=False)
    created_at = db.Column(db.DateTime, default=lambda: now_utc(), index=True)

    __table_args__ = (
        UniqueConstraint("fingerprint", name="uq_items_fingerprint"),
    )


class RunLog(db.Model):
    __tablename__ = "run_logs"
    id = db.Column(db.Integer, primary_key=True)
    started_at = db.Column(db.DateTime, default=lambda: now_utc())
    finished_at = db.Column(db.DateTime, nullable=True)
    status = db.Column(db.String(40), default="running")  # 'running','ok','error'
    summary = db.Column(db.Text, default="")
    detail = db.Column(db.Text, default="")  # append text logs


# ─────────────────────────────────────────────────────────────────────────────
# Logging helper that works across threads/sessions
# ─────────────────────────────────────────────────────────────────────────────

def record_log(run_or_id: Optional[object], level: str, msg: str):
    """
    Accept either a RunLog instance or a run_id (int) or None.
    Always fetch a fresh RunLog using db.session.get(run_id) before modifying, so
    modifications happen in the current thread/session and avoid cross-thread ORM reuse.
    """
    line = f"[{now_utc().isoformat(sep=' ', timespec='seconds')}] {level.upper()}: {msg}\n"
    # Attempt to write to the DB-run detail if possible
    if run_or_id is not None:
        try:
            rid = run_or_id.id if hasattr(run_or_id, "id") else int(run_or_id)
        except Exception:
            rid = None

        if rid is not None:
            try:
                # Fetch the RunLog fresh in THIS session
                r = db.session.get(RunLog, rid)
                if r is not None:
                    r.detail = (r.detail or "") + line
                    # commit right away so UI can read logs while run continues
                    db.session.commit()
                else:
                    LOG.warning("record_log: run id %s not found", rid)
            except Exception as e:
                # If we cannot write to DB for any reason (concurrency/connection),
                # fallback to stdout logging and avoid raising to crash worker.
                try:
                    db.session.rollback()
                except Exception:
                    pass
                LOG.exception("record_log: failed to write to DB, falling back to stdout: %s", e)

    # Always log to stdout/stderr logger
    LOG.log(getattr(logging, level.upper(), logging.INFO), msg)


# ─────────────────────────────────────────────────────────────────────────────
# Providers
# ─────────────────────────────────────────────────────────────────────────────

class BaseProvider:
    key = "base"
    label = "Base"

    def fetch(self, source: Source, settings: Dict[str, str]) -> Tuple[int, int, List[Dict[str, Any]]]:
        raise NotImplementedError

    def _insert_item(self, source: Source, payload: Dict[str, Any]) -> Tuple[bool, Optional[int]]:
        title = payload.get("title") or ""
        url = payload.get("url") or ""
        jurisdiction = payload.get("jurisdiction") or (source.jurisdiction or "USA")
        status = payload.get("status") or "unknown"
        passed_date = payload.get("passed_date")
        effective_date = payload.get("effective_date")
        summary = payload.get("summary")
        text = payload.get("text")
        external_id = payload.get("external_id")
        raw_json = payload.get("raw_json")

        core_fp = "|".join([
            (title or "").strip().lower(),
            (url or "").strip().lower(),
            (jurisdiction or "").strip().lower(),
            (external_id or "").strip().lower(),
            (passed_date.strftime("%Y-%m-%d") if passed_date else ""),
            (effective_date.strftime("%Y-%m-%d") if effective_date else ""),
        ])
        fp = sha256_s(core_fp)

        it = Item(
            source_id=source.id,
            title=title[:2000],
            summary=summary,
            text=text,
            url=url[:2000],
            jurisdiction=jurisdiction[:120],
            status=status[:40],
            passed_date=passed_date,
            effective_date=effective_date,
            external_id=(external_id[:512] if external_id else None),
            raw_json=(safe_json(raw_json) if raw_json is not None else None),
            fingerprint=fp,
        )
        try:
            db.session.add(it)
            db.session.commit()
            return True, it.id
        except IntegrityError:
            db.session.rollback()
            return False, None


class FederalRegisterProvider(BaseProvider):
    key = "federalregister"
    label = "Federal Register (rules)"

    def fetch(self, source: Source, settings: Dict[str, str]) -> Tuple[int, int, List[Dict[str, Any]]]:
        cfg = source.config()
        days_back = int(cfg.get("days_back", 7))
        types = cfg.get("types", ["RULE"])

        since = (now_utc() - timedelta(days=days_back)).strftime("%Y-%m-%d")
        params = {
            "per_page": 200,
            "order": "newest",
            "conditions[publication_date][gte]": since,
        }
        for t in types:
            params.setdefault("conditions[type][]", [])
            params["conditions[type][]"].append(t)

        r = requests.get("https://www.federalregister.gov/api/v1/documents.json", params=params, timeout=30)
        r.raise_for_status()
        data = r.json()
        results = data.get("results", [])

        added = 0
        skipped = 0
        dbg = []
        for d in results:
            title = (d.get("title") or "").strip()
            url = d.get("html_url") or d.get("pdf_url") or d.get("json_url") or ""
            external_id = d.get("document_number")
            effective_on = as_dt(d.get("effective_on"))
            publication_date = as_dt(d.get("publication_date"))

            payload = {
                "title": title,
                "url": url,
                "jurisdiction": "USA",
                "status": "effective" if effective_on else "passed",
                "passed_date": publication_date,
                "effective_date": effective_on,
                "summary": d.get("abstract"),
                "text": None,
                "external_id": external_id,
                "raw_json": d,
            }
            ok, _id = self._insert_item(source, payload)
            if ok:
                added += 1
            else:
                skipped += 1
            dbg.append({"title": title, "id": external_id, "ok": ok})

        return added, skipped, dbg


class GovInfoPLAWProvider(BaseProvider):
    key = "govinfo"
    label = "GovInfo Public Laws (PLAW)"

    def fetch(self, source: Source, settings: Dict[str, str]) -> Tuple[int, int, List[Dict[str, Any]]]:
        api_key = settings.get("govinfo_api_key", "").strip()
        if not api_key:
            raise RuntimeError("GovInfo API key not set in Settings.")

        cfg = source.config()
        days_back = int(cfg.get("days_back", 30))
        since = (now_utc() - timedelta(days=days_back)).strftime("%Y-%m-%d")
        url = f"https://api.govinfo.gov/collections/PLAW/{since}"
        params = {"pageSize": 100, "api_key": api_key}

        r = requests.get(url, params=params, timeout=30)
        r.raise_for_status()
        data = r.json()
        packages = data.get("packages", []) or []

        added = 0
        skipped = 0
        dbg = []

        for p in packages:
            package_id = p.get("packageId")
            title = p.get("title") or ""
            date_issued = as_dt(p.get("dateIssued"))
            details_url = f"https://www.govinfo.gov/app/details/{package_id}" if package_id else ""

            payload = {
                "title": title,
                "url": details_url,
                "jurisdiction": "USA",
                "status": "passed",
                "passed_date": date_issued,
                "effective_date": None,
                "summary": None,
                "text": None,
                "external_id": package_id,
                "raw_json": p,
            }

            ok, _id = self._insert_item(source, payload)
            if ok:
                added += 1
            else:
                skipped += 1
            dbg.append({"title": title[:80], "id": package_id, "ok": ok})

        return added, skipped, dbg


class CongressGovProvider(BaseProvider):
    key = "congress"
    label = "Congress.gov (Published Laws)"

    def fetch(self, source: Source, settings: Dict[str, str]) -> Tuple[int, int, List[Dict[str, Any]]]:
        api_key = settings.get("congress_api_key", "").strip()
        if not api_key:
            raise RuntimeError("Congress.gov API key not set in Settings.")

        cfg = source.config()
        days_back = int(cfg.get("days_back", 30))
        since = (now_utc() - timedelta(days=days_back)).strftime("%Y-%m-%d")
        to = now_utc().strftime("%Y-%m-%d")

        url = "https://api.congress.gov/v3/published-law"
        params = {
            "fromDateTime": f"{since}T00:00:00Z",
            "toDateTime": f"{to}T23:59:59Z",
            "limit": 250,
        }
        headers = {"X-API-Key": api_key}

        r = requests.get(url, params=params, headers=headers, timeout=30)
        r.raise_for_status()
        data = r.json()

        laws = data.get("publishedLaws", []) or []
        added = 0
        skipped = 0
        dbg = []

        for law in laws:
            title = law.get("title") or law.get("popularTitle") or law.get("number") or "Public Law"
            number = law.get("number")
            latest = law.get("latestAction") or {}
            action_date = as_dt(latest.get("actionDate"))
            links = law.get("links", []) or []
            detail_url = ""
            for L in links:
                if isinstance(L, dict) and L.get("url"):
                    detail_url = L["url"]
                    break

            payload = {
                "title": title,
                "url": detail_url or "https://www.congress.gov/",
                "jurisdiction": "USA",
                "status": "passed",
                "passed_date": action_date,
                "effective_date": None,
                "summary": None,
                "text": None,
                "external_id": number,
                "raw_json": law,
            }
            ok, _id = self._insert_item(source, payload)
            if ok:
                added += 1
            else:
                skipped += 1

            dbg.append({"title": title[:80], "id": number, "ok": ok})

        return added, skipped, dbg


class RSSProvider(BaseProvider):
    key = "rss"
    label = "Generic RSS/Atom"

    def fetch(self, source: Source, settings: Dict[str, str]) -> Tuple[int, int, List[Dict[str, Any]]]:
        if feedparser is None:
            raise RuntimeError("feedparser not installed. pip install feedparser")

        feed = feedparser.parse(source.url)
        added = 0
        skipped = 0
        dbg = []

        cfg = source.config()
        default_status = cfg.get("status", "unknown")
        default_juris = source.jurisdiction or cfg.get("jurisdiction", "USA")
        date_field = cfg.get("date_field", "published")  # 'published' or 'updated'

        for e in feed.entries:
            title = (getattr(e, "title", "") or "").strip()
            link = getattr(e, "link", "") or ""
            summary = getattr(e, "summary", None)
            external_id = getattr(e, "id", None) or link

            dt = None
            if date_field == "published":
                dt = getattr(e, "published", None) or getattr(e, "updated", None)
            else:
                dt = getattr(e, "updated", None) or getattr(e, "published", None)
            dt_parsed = None
            if dt:
                try:
                    parsed = getattr(e, f"{date_field}_parsed", None) or getattr(e, "published_parsed", None) or getattr(e, "updated_parsed", None)
                    if parsed:
                        dt_parsed = datetime(*parsed[:6])
                except Exception:
                    dt_parsed = None

            payload = {
                "title": title,
                "url": link,
                "jurisdiction": default_juris,
                "status": default_status,
                "passed_date": dt_parsed,
                "effective_date": None,
                "summary": summary,
                "text": None,
                "external_id": external_id,
                "raw_json": e,
            }
            ok, _id = self._insert_item(source, payload)
            if ok:
                added += 1
            else:
                skipped += 1
            dbg.append({"title": title[:80], "ok": ok})

        return added, skipped, dbg


class CustomHTMLProvider(BaseProvider):
    key = "custom_html"
    label = "Custom HTML (CSS selectors)"

    def fetch(self, source: Source, settings: Dict[str, str]) -> Tuple[int, int, List[Dict[str, Any]]]:
        if BeautifulSoup is None:
            raise RuntimeError("bs4 not installed. pip install beautifulsoup4")

        cfg = source.config()
        sel_item = cfg.get("item")
        sel_title = cfg.get("title")
        sel_link = cfg.get("link")  # optional separate link selector
        link_attr = cfg.get("link_attr", "href")
        sel_date = cfg.get("date", None)
        default_status = cfg.get("status", "unknown")
        default_juris = cfg.get("jurisdiction", source.jurisdiction or "USA")

        if not (sel_item and sel_title):
            raise RuntimeError("Custom HTML requires at least 'item' and 'title' selectors in config.")

        r = requests.get(source.url, timeout=30)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")
        nodes = soup.select(sel_item)

        added = 0
        skipped = 0
        dbg = []

        for n in nodes:
            tit_node = n.select_one(sel_title)
            if not tit_node:
                continue
            title = (tit_node.get_text(" ", strip=True) or "").strip()
            link = ""
            if sel_link:
                link_node = n.select_one(sel_link)
                if link_node and link_attr in link_node.attrs:
                    link = link_node[link_attr]
            else:
                if tit_node and tit_node.name == "a" and link_attr in tit_node.attrs:
                    link = tit_node[link_attr]
            if link and link.startswith("/"):
                from urllib.parse import urljoin
                link = urljoin(source.url, link)

            dt_parsed = None
            if sel_date:
                dnode = n.select_one(sel_date)
                if dnode:
                    rawd = dnode.get_text(" ", strip=True)
                    dt_parsed = as_dt(rawd)
                    if dt_parsed is None:
                        for fmt in ("%b %d, %Y", "%m/%d/%Y", "%B %d, %Y"):
                            try:
                                dt_parsed = datetime.strptime(rawd, fmt)
                                break
                            except Exception:
                                pass

            payload = {
                "title": title,
                "url": link or source.url,
                "jurisdiction": default_juris,
                "status": default_status,
                "passed_date": dt_parsed,
                "effective_date": None,
                "summary": None,
                "text": None,
                "external_id": link or title,
                "raw_json": {"title": title, "link": link},
            }

            ok, _id = self._insert_item(source, payload)
            if ok:
                added += 1
            else:
                skipped += 1

            dbg.append({"title": title[:80], "ok": ok})

        return added, skipped, dbg


PROVIDERS: Dict[str, BaseProvider] = {
    FederalRegisterProvider.key: FederalRegisterProvider(),
    GovInfoPLAWProvider.key: GovInfoPLAWProvider(),
    CongressGovProvider.key: CongressGovProvider(),
    RSSProvider.key: RSSProvider(),
    CustomHTMLProvider.key: CustomHTMLProvider(),
}


# ─────────────────────────────────────────────────────────────────────────────
# Job Runner
# ─────────────────────────────────────────────────────────────────────────────

def run_sources(source_ids: Optional[List[int]] = None) -> int:
    """
    Run fetch on all enabled sources (or the given subset).
    Returns RunLog.id
    """
    # Create the RunLog in the REQUEST thread and commit so we have an ID.
    run = RunLog()
    db.session.add(run)
    db.session.commit()
    run_id = run.id

    def _work():
        # Re-fetch the RunLog inside this thread's app context/session
        r = db.session.get(RunLog, run_id)
        if r is None:
            # Very unlikely, but handle gracefully
            LOG.error("Worker: could not find RunLog id=%s", run_id)
        added_total = 0
        skipped_total = 0
        ok_sources = 0
        err_sources = 0

        try:
            q = Source.query
            if source_ids:
                q = q.filter(Source.id.in_(source_ids))
            else:
                q = q.filter_by(enabled=True)
            sources_list = q.order_by(Source.id.asc()).all()

            settings = {
                "congress_api_key": Setting.get("congress_api_key", "") or "",
                "govinfo_api_key": Setting.get("govinfo_api_key", "") or "",
            }

            record_log(run_id, "info", f"Running {len(sources_list)} sources...")
            for src in sources_list:
                start_one = time.time()
                prov = PROVIDERS.get(src.provider)
                if not prov:
                    record_log(run_id, "error", f"Unknown provider '{src.provider}' for source '{src.name}'")
                    try:
                        src.last_status = "error"
                        db.session.commit()
                    except Exception:
                        db.session.rollback()
                    err_sources += 1
                    continue

                try:
                    added, skipped, dbg = prov.fetch(src, settings)
                    try:
                        src.last_run_at = now_utc()
                        src.last_status = "ok"
                        db.session.commit()
                    except Exception:
                        db.session.rollback()
                    dt = time.time() - start_one
                    record_log(run_id, "info",
                               f"[{src.name}] provider={src.provider} added={added} skipped={skipped} ({dt:.1f}s)")
                    added_total += added
                    skipped_total += skipped
                    ok_sources += 1
                except Exception as e:
                    try:
                        src.last_status = "error"
                        src.last_run_at = now_utc()
                        db.session.commit()
                    except Exception:
                        db.session.rollback()
                    record_log(run_id, "error", f"[{src.name}] FAILED: {e}")
                    err_sources += 1

            # Write summary
            try:
                r = db.session.get(RunLog, run_id)
                if r:
                    r.status = "ok"
                    r.summary = json.dumps({
                        "sources_ok": ok_sources,
                        "sources_error": err_sources,
                        "added": added_total,
                        "skipped": skipped_total,
                    })
                    db.session.commit()
            except Exception:
                db.session.rollback()
        except Exception as e:
            record_log(run_id, "error", f"Run failed: {e}")
            try:
                r = db.session.get(RunLog, run_id)
                if r:
                    r.status = "error"
                    db.session.commit()
            except Exception:
                db.session.rollback()
        finally:
            # finalize finished_at in this thread/session
            try:
                r = db.session.get(RunLog, run_id)
                if r:
                    r.finished_at = now_utc()
                    db.session.commit()
            except Exception:
                db.session.rollback()

    # Ensure single runner at a time
    if not RUN_LOCK.acquire(blocking=False):
        record_log(run_id, "error", "Another run is already in progress.")
        try:
            rr = db.session.get(RunLog, run_id)
            if rr:
                rr.status = "error"
                rr.finished_at = now_utc()
                db.session.commit()
        except Exception:
            db.session.rollback()
        return run_id

    # Wrap the worker with an application context and always release the lock.
    def _thread_entry():
        with app.app_context():
            try:
                _work()
            finally:
                # ALWAYS release the lock, even if _work() raised.
                try:
                    RUN_LOCK.release()
                except Exception:
                    LOG.exception("Failed to release RUN_LOCK")

    t = threading.Thread(target=_thread_entry, daemon=True)
    t.start()
    return run_id


# ─────────────────────────────────────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────────────────────────────────────

@app.route("/")
def dashboard():
    # Compute "today (UTC)" boundaries with our helper
    today_start = now_utc().replace(hour=0, minute=0, second=0, microsecond=0)
    today_end = now_utc().replace(hour=23, minute=59, second=59, microsecond=0)

    total_items = db.session.query(func.count(Item.id)).scalar() or 0
    todays_effective = Item.query.filter(
        Item.effective_date >= today_start,
        Item.effective_date < today_end
    ).count()
    recent_runs = RunLog.query.order_by(RunLog.id.desc()).limit(10).all()
    sources = Source.query.order_by(Source.id.desc()).limit(10).all()
    return render_template("dashboard.html",
                           total_items=total_items,
                           todays_effective=todays_effective,
                           recent_runs=recent_runs,
                           sources=sources)


@app.route("/run", methods=["POST"])
def run_all():
    run_id = run_sources(None)
    flash(f"Triggered run #{run_id}", "info")
    return redirect(url_for("dashboard"))


@app.route("/run/source/<int:source_id>", methods=["POST"])
def run_one(source_id):
    run_id = run_sources([source_id])
    flash(f"Triggered run #{run_id} for source {source_id}", "info")
    return redirect(url_for("sources_view"))


@app.route("/items")
def items_view():
    q = Item.query
    status = request.args.get("status")
    jur = request.args.get("jurisdiction")
    reviewed = request.args.get("reviewed")

    if status:
        q = q.filter_by(status=status)
    if jur:
        q = q.filter_by(jurisdiction=jur)
    if reviewed == "yes":
        q = q.filter_by(reviewed=True)
    elif reviewed == "no":
        q = q.filter_by(reviewed=False)

    q = q.order_by(Item.created_at.desc())
    items = q.limit(500).all()

    return render_template("items.html", items=items)


@app.route("/items/bulk", methods=["POST"])
def items_bulk():
    action = request.form.get("action")
    ids = request.form.getlist("ids")
    ids = [int(x) for x in ids if x.isdigit()]

    if not ids:
        flash("No items selected.", "warning")
        return redirect(url_for("items_view"))

    updated = 0
    if action == "mark_reviewed":
        updated = Item.query.filter(Item.id.in_(ids)).update({Item.reviewed: True}, synchronize_session=False)
        db.session.commit()
        flash(f"Marked {updated} items reviewed.", "success")
    elif action == "mark_unreviewed":
        updated = Item.query.filter(Item.id.in_(ids)).update({Item.reviewed: False}, synchronize_session=False)
        db.session.commit()
        flash(f"Marked {updated} items unreviewed.", "success")
    else:
        flash("Unknown bulk action.", "danger")

    return redirect(url_for("items_view"))


@app.route("/sources")
def sources_view():
    sources = Source.query.order_by(Source.id.desc()).all()
    return render_template("sources.html", sources=sources, providers=PROVIDERS)


@app.route("/sources/new", methods=["GET", "POST"])
def source_new():
    if request.method == "POST":
        name = request.form.get("name", "").strip()
        provider = request.form.get("provider", "").strip()
        url = request.form.get("url", "").strip()
        jurisdiction = request.form.get("jurisdiction", "").strip() or "USA"
        enabled = bool(request.form.get("enabled"))
        config = request.form.get("config_json", "").strip() or "{}"

        try:
            json.loads(config)
        except Exception:
            flash("Config JSON is invalid.", "danger")
            return redirect(url_for("source_new"))

        s = Source(
            name=name, provider=provider, url=url,
            jurisdiction=jurisdiction, enabled=enabled,
            config_json=config
        )
        db.session.add(s)
        db.session.commit()
        flash("Source created.", "success")
        return redirect(url_for("sources_view"))

    return render_template("source_edit.html", mode="new", providers=PROVIDERS, source=None)


@app.route("/sources/<int:source_id>/edit", methods=["GET", "POST"])
def source_edit(source_id):
    s = db.session.get(Source, source_id)
    if not s:
        flash("Source not found.", "danger")
        return redirect(url_for("sources_view"))

    if request.method == "POST":
        s.name = request.form.get("name", "").strip()
        s.provider = request.form.get("provider", "").strip()
        s.url = request.form.get("url", "").strip()
        s.jurisdiction = request.form.get("jurisdiction", "").strip() or "USA"
        s.enabled = bool(request.form.get("enabled"))
        config = request.form.get("config_json", "").strip() or "{}"
        try:
            json.loads(config)
        except Exception:
            flash("Config JSON is invalid.", "danger")
            return redirect(url_for("source_edit", source_id=source_id))
        s.config_json = config
        db.session.commit()
        flash("Source updated.", "success")
        return redirect(url_for("sources_view"))

    return render_template("source_edit.html", mode="edit", providers=PROVIDERS, source=s)


@app.route("/sources/<int:source_id>/delete", methods=["POST"])
def source_delete(source_id):
    s = db.session.get(Source, source_id)
    if not s:
        flash("Source not found.", "danger")
    else:
        db.session.delete(s)
        db.session.commit()
        flash("Source deleted.", "info")
    return redirect(url_for("sources_view"))


@app.route("/settings", methods=["GET", "POST"])
def settings_view():
    if request.method == "POST":
        for key in ["congress_api_key", "govinfo_api_key"]:
            val = request.form.get(key, "")
            Setting.set(key, val or "")
        flash("Settings saved.", "success")
        return redirect(url_for("settings_view"))

    settings = {
        "congress_api_key": Setting.get("congress_api_key", "") or "",
        "govinfo_api_key": Setting.get("govinfo_api_key", "") or "",
    }
    return render_template("settings.html", settings=settings)


@app.route("/logs")
def logs_view():
    runs = RunLog.query.order_by(RunLog.id.desc()).limit(50).all()
    return render_template("logs.html", runs=runs)


@app.route("/logs/<int:run_id>")
def logs_detail(run_id):
    r = db.session.get(RunLog, run_id)
    if not r:
        return "Not found", 404
    return Response(r.detail or "", mimetype="text/plain")


@app.route("/export")
def export_view():
    return render_template("export.html")


@app.route("/export/csv")
def export_csv():
    items = Item.query.order_by(Item.id.desc()).limit(10000).all()

    def row(i: Item):
        return [
            i.id, i.title, i.url, i.jurisdiction, i.status,
            i.passed_date.isoformat() if i.passed_date else "",
            i.effective_date.isoformat() if i.effective_date else "",
            i.reviewed, i.source_id, i.external_id or "",
            (i.created_at.isoformat() if i.created_at else "")
        ]

    def generate():
        head = ["id", "title", "url", "jurisdiction", "status",
                "passed_date", "effective_date", "reviewed", "source_id", "external_id", "created_at"]
        yield ",".join(head) + "\n"
        for i in items:
            out = []
            for col in row(i):
                s = str(col).replace('"', '""')
                if "," in s or "\n" in s:
                    s = f'"{s}"'
                out.append(s)
            yield ",".join(out) + "\n"

    return Response(generate(), mimetype="text/csv",
                    headers={"Content-Disposition": "attachment; filename=lawwatch_items.csv"})


@app.route("/export/json")
def export_json():
    items = Item.query.order_by(Item.id.desc()).limit(10000).all()
    out = []
    for i in items:
        out.append({
            "id": i.id,
            "title": i.title,
            "url": i.url,
            "jurisdiction": i.jurisdiction,
            "status": i.status,
            "passed_date": i.passed_date.isoformat() if i.passed_date else None,
            "effective_date": i.effective_date.isoformat() if i.effective_date else None,
            "reviewed": i.reviewed,
            "source_id": i.source_id,
            "external_id": i.external_id,
            "created_at": i.created_at.isoformat() if i.created_at else None,
        })
    return Response(json.dumps(out, ensure_ascii=False, indent=2), mimetype="application/json")


# ─────────────────────────────────────────────────────────────────────────────
# CLI bootstrap
# ─────────────────────────────────────────────────────────────────────────────

@app.cli.command("init-db")
def _init_db():
    """Initialize DB and add a few starter sources."""
    db.create_all()

    if Source.query.count() == 0:
        fr = Source(
            name="Federal Register — Recent Rules (7d)",
            provider="federalregister",
            url="https://www.federalregister.gov/",
            jurisdiction="USA",
            enabled=True,
            config_json=json.dumps({"days_back": 7, "types": ["RULE"]}),
        )

        rss_example = Source(
            name="Example RSS feed",
            provider="rss",
            url="https://www.floridaleagueofcities.com/rss",  # Replace with a real legislative RSS you want
            jurisdiction="FL",
            enabled=False,
            config_json=json.dumps({"status": "passed", "date_field": "published"}),
        )

        db.session.add_all([fr, rss_example])
        db.session.commit()
        print("Initialized DB with starter sources.")

    print("DB ready.")


# ─────────────────────────────────────────────────────────────────────────────
# App startup
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    # Create tables if they don't exist
    with app.app_context():
        db.create_all()

    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=True)
