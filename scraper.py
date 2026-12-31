#!/usr/bin/env python3
"""JAMB past-question archiver for https://myschool.ng/classroom (personal archive).

One run = download the SQLite database from B2, scrape a time-boxed batch,
upload new images and the database. Every URL is tracked, so runs resume.

Site layout this relies on (observed Dec 2026):
  /classroom                                        -> subject links
  /classroom/<subject>?exam_type=jamb&exam_year=Y   -> listing (&page=N)
  /classroom/<subject>/<id>                         -> one question: stem in <h1>, correct row
                                                       in green, "Correct Option b" badge
Listing pages have no question stems, so they are only used to find question links.
The HTML selectors are heuristics. Run DIAGNOSTIC_MODE=1 first.
"""
from __future__ import annotations

import base64
import copy
import gzip
import hashlib
import io
import json
import logging
import os
import random
import re
import shutil
import signal
import sqlite3
import sys
import time
import unicodedata
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit

import requests
from bs4 import BeautifulSoup, NavigableString, Tag
from bs4.element import PreformattedString
from PIL import Image, ImageOps

BASE = "https://myschool.ng"
ROOT = f"{BASE}/classroom"
SITE = "myschool.ng"
DB_FILE = Path("jamb.sqlite")
DB_KEY = "db/jamb.sqlite.gz"      # gzipped to save storage and download quota
STATE_KEY = "db/state.json"
PARSER_VERSION = 4   # raising this re-fetches every saved question once
BROWSER_AGENT = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
                 "Chrome/120.0.0.0 Safari/537.36")
NOT_SUBJECTS = {"jamb-syllabus", "jamb-brochure", "syllabus", "brochure", "video-lessons",
                "topic-videos", "novels", "exam", "search", "bookmarks", "questions"}
JAMB_EXAMS = {"jamb", "utme"}

log = logging.getLogger("jamb")


# ---------------------------------------------------------------- configuration
def _int(name: str, default: int) -> int:
    value = os.getenv(name, "").strip()
    return int(value) if value else default


def _flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _list(name: str) -> list[str]:
    return [s.strip().lower() for s in os.getenv(name, "").split(",") if s.strip()]


@dataclass
class Config:
    max_pages: int = field(default_factory=lambda: _int("MAX_PAGES_PER_RUN", 10))
    max_minutes: int = field(default_factory=lambda: _int("MAX_RUNTIME_MINUTES", 50))
    checkpoint_minutes: int = field(default_factory=lambda: _int("CHECKPOINT_MINUTES", 15))
    delay_min: float = 1.5
    delay_max: float = 2.0
    timeout: int = field(default_factory=lambda: _int("REQUEST_TIMEOUT", 25))
    max_attempts: int = field(default_factory=lambda: _int("MAX_ATTEMPTS", 3))
    year_from: int = field(default_factory=lambda: _int("YEAR_FROM", 1978))
    year_to: int = field(default_factory=lambda: _int("YEAR_TO", 2026))
    subjects: list[str] = field(default_factory=lambda: _list("SUBJECTS"))
    priority_subjects: list[str] = field(default_factory=lambda: _list("PRIORITY_SUBJECTS"))
    max_image_mb: int = field(default_factory=lambda: _int("MAX_IMAGE_STORAGE_MB", 2000))
    keep_db_versions: int = field(default_factory=lambda: _int("KEEP_DB_VERSIONS", 3))
    refresh: bool = field(default_factory=lambda: _flag("REFRESH"))
    retry_failed: bool = field(default_factory=lambda: _flag("RETRY_FAILED"))
    reparse_missing: bool = field(default_factory=lambda: _flag("REPARSE_MISSING_ANSWERS"))

    @property
    def user_agent(self) -> str:
        return os.getenv("USER_AGENT", "").strip() or BROWSER_AGENT

    def fingerprint(self) -> str:
        return f"v{PARSER_VERSION}|{sorted(self.subjects)}|{self.year_from}-{self.year_to}"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


# ---------------------------------------------------------------- storage
class LocalStore:
    """Folder-backed store for testing without B2 (STORAGE_BACKEND=local)."""

    def __init__(self, root: str = "local_store"):
        self.root = Path(root)

    def get(self, key: str, dest: Path) -> bool:
        if not (self.root / key).exists():
            return False
        shutil.copy(self.root / key, dest)
        return True

    def put_bytes(self, key: str, data: bytes, content_type: str) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def put_file(self, key: str, src: Path, content_type: str) -> None:
        self.put_bytes(key, src.read_bytes(), content_type)

    def exists(self, key: str) -> bool:
        return (self.root / key).exists()

    def prune_versions(self, key: str, keep: int) -> None:
        pass


class B2Store:
    """Backblaze B2 through its S3-compatible API. All settings come from env vars."""

    def __init__(self):
        import boto3
        from botocore.config import Config as BotoConfig

        missing = [n for n in ("B2_KEY_ID", "B2_APP_KEY", "B2_BUCKET", "B2_ENDPOINT") if not os.getenv(n)]
        if missing:
            raise SystemExit(f"Missing environment variables: {', '.join(missing)}")
        endpoint = os.environ["B2_ENDPOINT"].strip()
        region = re.search(r"s3\.([a-z0-9-]+)\.backblazeb2", endpoint)
        options = {"retries": {"max_attempts": 5, "mode": "standard"}}
        try:  # newer boto3 adds checksum headers that some S3 clones reject
            boto_cfg = BotoConfig(request_checksum_calculation="when_required",
                                  response_checksum_validation="when_required", **options)
        except TypeError:
            boto_cfg = BotoConfig(**options)
        self.client = boto3.client(
            "s3", endpoint_url=endpoint, region_name=region.group(1) if region else None,
            aws_access_key_id=os.environ["B2_KEY_ID"],
            aws_secret_access_key=os.environ["B2_APP_KEY"], config=boto_cfg)
        self.bucket = os.environ["B2_BUCKET"].strip()

    @staticmethod
    def _is_missing(exc) -> bool:
        return exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}

    def get(self, key: str, dest: Path) -> bool:
        from botocore.exceptions import ClientError
        try:
            self.client.download_file(self.bucket, key, str(dest))
            return True
        except ClientError as exc:
            if self._is_missing(exc):
                return False
            raise  # never treat an auth/network error as "no database yet"

    def exists(self, key: str) -> bool:
        from botocore.exceptions import ClientError
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as exc:
            if self._is_missing(exc):
                return False
            raise

    def put_bytes(self, key: str, data: bytes, content_type: str) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data, ContentType=content_type)

    def put_file(self, key: str, src: Path, content_type: str) -> None:
        self.client.upload_file(str(src), self.bucket, key, ExtraArgs={"ContentType": content_type})

    def prune_versions(self, key: str, keep: int) -> None:
        """B2 keeps every overwritten version by default; delete all but the newest few."""
        try:
            resp = self.client.list_object_versions(Bucket=self.bucket, Prefix=key)
            versions = sorted((v for v in resp.get("Versions", []) if v["Key"] == key),
                              key=lambda v: v["LastModified"], reverse=True)
            for old in versions[max(keep, 1):]:
                self.client.delete_object(Bucket=self.bucket, Key=key, VersionId=old["VersionId"])
        except Exception as exc:  # not fatal, but storage will grow
            log.warning("Could not prune old versions of %s: %s", key, exc)


def make_store():
    if os.getenv("STORAGE_BACKEND", "b2").lower() == "local":
        return LocalStore(os.getenv("LOCAL_STORE_DIR", "local_store"))
    return B2Store()


def fetch_database(store, dest: Path = DB_FILE) -> bool:
    """Download and unpack the database. False means none exists yet."""
    packed = dest.with_suffix(".sqlite.gz")
    if not store.get(DB_KEY, packed):
        return False
    with gzip.open(packed, "rb") as src, open(dest, "wb") as out:
        shutil.copyfileobj(src, out)
    packed.unlink()
    return True


def save_database(store, conn: sqlite3.Connection, keep: int, path: Path = DB_FILE) -> None:
    conn.commit()
    status = conn.execute("PRAGMA quick_check").fetchone()[0]
    if status != "ok":
        raise RuntimeError(f"Database failed integrity check, not uploading: {status}")
    packed = path.with_suffix(".sqlite.gz")
    with open(path, "rb") as src, gzip.open(packed, "wb", compresslevel=6) as out:
        shutil.copyfileobj(src, out)
    store.put_file(DB_KEY, packed, "application/gzip")
    log.info("Database uploaded (%.1f MB compressed)", packed.stat().st_size / 1e6)
    packed.unlink()
    store.prune_versions(DB_KEY, keep)


# ---------------------------------------------------------------- database
SCHEMA = """
CREATE TABLE IF NOT EXISTS discovered_links(
  id INTEGER PRIMARY KEY, url TEXT NOT NULL UNIQUE, parent_url TEXT,
  link_type TEXT NOT NULL DEFAULT 'unknown', exam TEXT, subject TEXT, year INTEGER,
  status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT, discovered_at TEXT NOT NULL, processed_at TEXT,
  priority INTEGER NOT NULL DEFAULT 100000);
CREATE INDEX IF NOT EXISTS ix_links_queue ON discovered_links(status, link_type, priority, id);
CREATE TABLE IF NOT EXISTS questions(
  id INTEGER PRIMARY KEY, source_url TEXT NOT NULL UNIQUE, source_site TEXT NOT NULL,
  exam TEXT, subject TEXT, year INTEGER, question_number INTEGER,
  question_text TEXT, question_html_cleaned TEXT, context_text TEXT,
  option_a TEXT, option_b TEXT, option_c TEXT, option_d TEXT, option_e TEXT,
  correct_answer TEXT, explanation TEXT, explanation_html_cleaned TEXT,
  image_keys TEXT NOT NULL DEFAULT '[]', content_hash TEXT, duplicate_group_hash TEXT,
  canonical_question_id INTEGER, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_q_dup ON questions(duplicate_group_hash);
CREATE INDEX IF NOT EXISTS ix_q_subject ON questions(subject, year);
CREATE TABLE IF NOT EXISTS images(
  id INTEGER PRIMARY KEY, question_id INTEGER REFERENCES questions(id), sha256 TEXT NOT NULL,
  original_url TEXT NOT NULL, b2_key TEXT NOT NULL, width INTEGER, height INTEGER,
  bytes INTEGER, mime_type TEXT, created_at TEXT NOT NULL,
  UNIQUE(question_id, original_url));
CREATE INDEX IF NOT EXISTS ix_img_url ON images(original_url);
CREATE TABLE IF NOT EXISTS run_log(
  run_id TEXT PRIMARY KEY, started_at TEXT, finished_at TEXT, pages_processed INTEGER DEFAULT 0,
  questions_added INTEGER DEFAULT 0, images_uploaded INTEGER DEFAULT 0,
  errors INTEGER DEFAULT 0, notes TEXT);
"""


def open_db(path: Path = DB_FILE) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


def add_link(conn, url, link_type, parent=None, subject=None, year=None,
             priority=100000, status="pending") -> None:
    conn.execute(
        "INSERT OR IGNORE INTO discovered_links(url,parent_url,link_type,exam,subject,year,status,"
        "discovered_at,priority) VALUES(?,?,?,?,?,?,?,?,?)",
        (url, parent, link_type, "JAMB", subject, year, status, now(), priority))


# ---------------------------------------------------------------- polite HTTP
class FetchError(Exception):
    def __init__(self, message: str, permanent: bool = False, blocked: bool = False):
        super().__init__(message)
        self.permanent, self.blocked = permanent, blocked


class Robots:
    """Longest-match robots.txt rules. urllib.robotparser uses first-match, which would
    ignore MySchool's 'Disallow' because 'Allow: /' is listed before it."""

    def __init__(self, text: str, agent: str = "jamb-archive-research"):
        groups: dict[str, list[tuple[bool, str]]] = {}
        agents, in_rules = [], False
        for line in text.splitlines():
            key, _, value = line.split("#")[0].partition(":")
            key, value = key.strip().lower(), value.strip()
            if key == "user-agent":
                if in_rules:
                    agents, in_rules = [], False
                agents.append(value.lower())
                groups.setdefault(value.lower(), [])
            elif key in ("allow", "disallow"):
                in_rules = True
                for a in agents:
                    if value:
                        groups[a].append((key == "allow", value))
        self.rules = next((r for a, r in groups.items() if a != "*" and a in agent), groups.get("*", []))

    def allowed(self, url: str) -> bool:
        parts = urlsplit(url)
        path = parts.path + (f"?{parts.query}" if parts.query else "")
        best = (0, True)
        for allow, pattern in self.rules:
            regex = re.escape(pattern).replace(r"\*", ".*").replace(r"\$", "$")
            if re.match(regex, path) and (len(pattern), allow) > best:
                best = (len(pattern), allow)
        return best[1]


def on_site(url: str) -> bool:
    host = (urlsplit(url).hostname or "").lower()
    return host == SITE or host.endswith("." + SITE)


class Fetcher:
    """Single-threaded client: 1.5-2 s between requests, 3 attempts on 429/5xx."""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": cfg.user_agent, "Accept-Language": "en"})
        self.last = 0.0
        self.robots: Robots | None = None

    def load_robots(self) -> None:
        try:
            text = self.get(f"{BASE}/robots.txt").text
        except FetchError as exc:
            if not (exc.permanent and "404" in str(exc)):
                raise
            text = ""
        self.robots = Robots(text)
        log.info("robots.txt:\n%s", text.strip() or "(none)")

    def _wait(self) -> None:
        pause = self.last + random.uniform(self.cfg.delay_min, self.cfg.delay_max) - time.monotonic()
        if pause > 0:
            time.sleep(pause)

    def get(self, url: str) -> requests.Response:
        if self.robots and on_site(url) and not self.robots.allowed(url):
            raise FetchError("disallowed by robots.txt", permanent=True)
        error = "unknown error"
        for attempt in range(1, 4):
            self._wait()
            retry_after = 0
            try:
                resp = self.session.get(url, timeout=self.cfg.timeout)
            except requests.RequestException as exc:
                error = type(exc).__name__
            else:
                code = resp.status_code
                if "/auth/login" in resp.url:
                    raise FetchError("login required (not bypassing)", permanent=True)
                if code == 200:
                    return resp
                if code in (404, 410):
                    raise FetchError(f"HTTP {code}", permanent=True)
                if code in (401, 403):
                    raise FetchError(f"HTTP {code} (access refused)", blocked=True)
                error = f"HTTP {code}"
                if code != 429 and code < 500:
                    raise FetchError(error)
                header = resp.headers.get("Retry-After", "")
                retry_after = min(int(header), 180) if header.isdigit() else 0
            finally:
                self.last = time.monotonic()
            if attempt < 3:
                time.sleep(max(retry_after, 5 * attempt ** 2))
        raise FetchError(f"{error} after 3 attempts", blocked=error == "HTTP 429")


# ---------------------------------------------------------------- HTML to text
BLOCKS = {"p", "div", "li", "ul", "ol", "table", "tr", "h1", "h2", "h3", "h4", "h5", "h6",
          "blockquote", "section", "article", "header", "footer", "pre"}


def node_text(node) -> str:
    """Readable text that keeps exponents (x^2) and does not split H<sub>2</sub>O."""
    out: list[str] = []

    def walk(n):
        if isinstance(n, NavigableString):
            math = n.parent is not None and n.parent.name == "script"
            if math or not isinstance(n, PreformattedString):  # skip comments/doctype
                out.append(re.sub(r"\s+", " ", str(n)))
            return
        if n.name == "script":
            if str(n.get("type", "")).startswith("math/tex"):
                out.append(f"\\({n.string or ''}\\)")
            return
        if n.name in ("style", "noscript", "button", "textarea", "select"):
            return
        if n.name == "br":
            out.append("\n")
            return
        if n.name == "img":
            out.append(" [image] ")
            return
        if n.name == "sup":
            inner = n.get_text(strip=True)
            if inner and inner.lower() not in ("st", "nd", "rd", "th"):
                out.append(f"^{inner}" if inner.isalnum() else f"^({inner})")
                return
        edge = "\n" if n.name in BLOCKS else (" " if n.name in ("td", "th") else "")
        out.append(edge)
        for child in n.children:
            walk(child)
        out.append(edge)

    walk(node)
    text = re.sub(r"[ \t\xa0]+", " ", "".join(out))
    return re.sub(r" ?\n[\n ]*", "\n", text).strip()


KEEP_TAGS = {"p", "br", "sub", "sup", "em", "strong", "b", "i", "u", "ul", "ol", "li", "table",
             "thead", "tbody", "tr", "td", "th", "img", "div", "pre", "blockquote", "script"}


def clean_html(nodes, base_url: str) -> str:
    """Keep formatting and images only: no classes, styles, scripts or forms."""
    soup = BeautifulSoup("".join(str(n) for n in nodes), "lxml")
    for tag in soup.find_all(["style", "noscript", "button", "form", "iframe", "input",
                              "textarea", "select", "script"]):
        if tag.name != "script" or not str(tag.get("type", "")).startswith("math/tex"):
            tag.decompose()
    for comment in soup.find_all(string=lambda t: isinstance(t, PreformattedString)):
        comment.extract()
    for tag in soup.find_all(True):
        if tag.name in ("html", "body", "head"):
            continue
        if "underline" in str(tag.get("style", "")):
            tag.name = "u"
        if tag.name not in KEEP_TAGS:
            tag.unwrap()
            continue
        if tag.name == "img":
            src = tag.get("data-src") or tag.get("src") or ""
            tag.attrs = {"src": urljoin(base_url, src), "alt": tag.get("alt", "")}
        elif tag.name == "script":
            tag.attrs = {"type": "math/tex"}
        else:
            tag.attrs = {k: v for k, v in tag.attrs.items() if k in ("colspan", "rowspan")}
    body = soup.body
    if body is None:
        return ""
    for tag in reversed(body.find_all(["div", "p", "ul", "ol", "li"])):  # empty wrappers
        if not tag.get_text(strip=True) and not tag.find(["img", "script", "br"]):
            tag.decompose()
    return body.decode_contents().strip()


# ---------------------------------------------------------------- option detection
LETTERS = "ABCDE"
PUNCT_MARKER = re.compile(r"^\(?\s*([A-Ea-e])\s*(?:\)|[.:](?=\s|$))\s*(.*)$", re.S)
CORRECT_LETTER = re.compile(
    r"correct\s+(?:option|answer)\s*(?:is|:|-|=)\s*[:\-]?\s*\(?([A-E])(?!\w)\)?(?=\s*(?:$|[.,;:()\n–-]))", re.I)
GREEN_CLASS = re.compile(r"^!?(?:bg-\[#DFFFEC\]|border-\[#0C5132\])$", re.I)
BADGE_LETTER = re.compile(  # used with fullmatch: "Correct Option b", "Correct Answer: B"
    r"\s*[\(\[]?\s*correct\s+(?:option|answer)\s*(?:is\b)?\s*[\)\]]?\s*[:=-]?\s*\(?([A-E])\)?\s*[\)\]]?\.?\s*", re.I)
LONE_LETTER = re.compile(r"\s*\(?([A-E])\)?\.?\s*", re.I)
BOOK_HEADER = re.compile(r"(?:(?:this question is )?(?:based on|from)) the (?:novel|text|book)\b[^?]{0,100}", re.I)
PAGE_TITLE = re.compile(r"past questions?|^myschool", re.I)
# The site's own badge is a short stand-alone string; a comment saying "correct answer is b" is not.
BADGE_STRING = re.compile(r"^\s*[\(\[]?\s*correct\s+(?:option|answer)\s*[\)\]]?\s*[:=-]?\s*(?:\(?[A-E]\)?)?\s*\.?\s*$", re.I)
ANSWER_BADGE = re.compile(r"[\(\[]?\s*correct\s+(?:option|answer)\s*[\)\]]?:?|[✓✔]", re.I)


@dataclass
class Option:
    letter: str
    text: str
    el: Tag | None = None
    printed: str = ""  # the label the site shows, which is sometimes mistyped

    def __post_init__(self):
        self.printed = self.printed or self.letter


def _is_text(node) -> bool:
    return isinstance(node, NavigableString) and not isinstance(node, PreformattedString) and bool(node.strip())


def _row_options(root: Tag) -> list[Option]:
    """Real option rows: a lone letter, then the content, in one container with no loose text.
    Letters are given by position, so a mistyped label (A, A, C, D) does not matter."""
    found = []
    for el in root.find_all(["span", "div", "strong", "b", "p"]):
        match, box = LONE_LETTER.fullmatch(node_text(el)), el.parent
        if not match or box is None:
            continue
        children = box.find_all(True, recursive=False)
        if len(children) < 2 or children[0] is not el or any(_is_text(c) for c in box.children):
            continue  # a letter inside a sentence is not a marker
        rest = [c for c in children[1:] if c.name != "svg"]
        if not rest:
            continue
        text = _option_text(" ".join(node_text(c) for c in rest))
        if not text and any(c.name == "img" or c.find("img") for c in rest):
            text = "[image]"
        found.append((match.group(1).upper(), text, box))  # empty rows keep their position
    if not 2 <= len(found) <= 5 or 2 * sum(f[0] == l for l, f in zip(LETTERS, found)) < len(found):
        return []  # most labels should still agree with their position
    return [Option(l, text, box, printed) for l, (printed, text, box) in zip(LETTERS, found) if text]


def _option_text(raw: str) -> str:
    return ANSWER_BADGE.sub("", raw).strip(" \n-–—")


def _punct_options(root: Tag) -> list[Option]:
    found: list[Option] = []
    for el in root.find_all(["li", "p", "div", "label", "span", "td", "tr", "a", "strong", "b"]):
        if len(found) == 5:
            break
        want = LETTERS[len(found)]
        match = PUNCT_MARKER.match(node_text(el))
        if not match or match.group(1).upper() != want:
            continue
        # A wrapper also "starts with a)"; prefer the deeper element that holds the content.
        deeper = (PUNCT_MARKER.match(node_text(c)) for c in el.find_all(True) if c.name != "img")
        if any(m and m.group(1).upper() == want and m.group(2).strip() for m in deeper):
            continue
        node, rest = el, match.group(2)
        while not rest.strip() and node is not root and node.parent is not None and node.parent is not root:
            parent_match = PUNCT_MARKER.match(node_text(node.parent))
            if not parent_match or parent_match.group(1).upper() != want:
                break
            node, rest = node.parent, parent_match.group(2)
        text = _option_text(rest) or ("[image]" if node.find("img") else "")
        if text:
            found.append(Option(want, text, node))
    return found


def _list_options(root: Tag) -> list[Option]:
    """<ol type="a"> style lists where the letters are not in the text."""
    lists = ([root] if root.name in ("ul", "ol") else []) + root.find_all(["ul", "ol"])
    for lst in lists:
        classes = " ".join(lst.get("class", []))
        if re.search(r"pagination|breadcrumb|nav|menu|social", classes, re.I) or lst.find_parent(["nav", "header", "footer"]):
            continue
        items = lst.find_all("li", recursive=False)
        if not 2 <= len(items) <= 5:
            continue
        if all(li.find("a", href=True) and node_text(li) == node_text(li.find("a")) for li in items):
            continue  # a menu, not options
        texts = [node_text(li) for li in items]
        # Strip a bare leading letter only if EVERY item has its own; "a parasite" must keep its "a".
        lettered = all(re.match(rf"{c}\s+\S", t, re.I) for c, t in zip(LETTERS, texts))
        options = []
        for letter, li, text in zip(LETTERS, items, texts):
            match = PUNCT_MARKER.match(text)
            if match:
                text = match.group(2)
            elif lettered:
                text = text[1:]
            options.append(Option(letter, _option_text(text), li))
        if all(o.text for o in options):
            return options
    return []


def _bare_options(root: Tag) -> list[Option]:
    """Layouts with the letter alone in its own element: <span>A</span><div>text</div>."""
    found: list[Option] = []
    for el in root.find_all(["span", "strong", "b", "div", "td", "p"]):
        if len(found) == 5:
            break
        want = LETTERS[len(found)]
        if node_text(el).rstrip(".)").upper() != want:
            continue
        node = el.parent
        while node is not None and node is not root:
            rest = node_text(node)[1:].lstrip(".) \n")
            if rest or node.find("img"):
                break
            node = node.parent
        if node is None or node is root:
            continue
        first = next((t for t in node.find_all(string=True) if _is_text(t)), None)
        if first is None or not _inside(first, el):
            continue  # "the part labelled <b>a</b>" is part of a sentence
        text = _option_text(node_text(node)[1:].lstrip(".) \n"))
        if text:
            found.append(Option(want, text, node))
    return found


def _line_options(root: Tag) -> list[Option]:
    """Options separated only by <br> inside one element."""
    lines = node_text(root).split("\n")
    found: list[Option] = []
    for i, line in enumerate(lines):
        match = PUNCT_MARKER.match(line)
        if match and len(found) < 5 and match.group(1).upper() == LETTERS[len(found)]:
            text = _option_text(match.group(2) or (lines[i + 1] if i + 1 < len(lines) else ""))
            if text:
                found.append(Option(LETTERS[len(found)], text))
    return found


def find_options(root: Tag) -> list[Option]:
    for strategy in (_row_options, _punct_options, _list_options, _bare_options, _line_options):
        options = strategy(root)
        if len(options) >= 2:
            return options
    return []


# ---------------------------------------------------------------- question parsing
EXAM_WORDS = r"post[\s-]?utme|jamb|utme|waec|neco|nabteb|gce"
LABEL = re.compile(rf"^(?:question\s*\d+\s*)?(?:[\w &()]{{0,40}}[,|:–-]\s*)?({EXAM_WORDS})\s*((?:19|20)\d{{2}})$", re.I)
DETAIL_PATH = re.compile(r"^/classroom/([a-z0-9-]+)/(\d+)/?$", re.I)
CHROME_TEXT = re.compile(r"view (?:explanation|answer).*|explanation\s*&\s*discuss.*|report (?:an )?(?:error|question).*|share|bookmark|go back|(?:next|previous) question", re.I)


@dataclass
class Question:
    url: str
    exam: str | None = None
    year: int | None = None
    number: int | None = None
    text: str = ""
    html: str = ""
    context: str = ""
    options: dict[str, str] = field(default_factory=dict)
    answer: str | None = None
    explanation: str = ""
    explanation_html: str = ""
    images: list[str] = field(default_factory=list)
    labels: str = ""  # the site's own option labels, e.g. "AACD"


def find_label(root: Tag):
    """Return (exam, year, element) for a short 'jamb 1978' style label."""
    for el in root.find_all(True):
        text = node_text(el).replace("\n", " ")
        if len(text) <= 70 and (match := LABEL.match(text)):
            exam = "post-utme" if "post" in text.lower() else match.group(1).lower()
            return exam, int(match.group(2)), el
    return None


def image_urls(nodes, base_url: str) -> list[str]:
    urls: list[str] = []
    for node in nodes:
        if not isinstance(node, Tag):
            continue
        for img in ([node] if node.name == "img" else node.find_all("img")):
            src = (img.get("data-src") or img.get("src") or "").strip()
            if not src:
                continue
            full = src if src.startswith("data:") else urljoin(base_url, src)
            if not full.startswith("data:") and re.search(
                    r"/storage/members/|avatar|logo|/(?:icons?|emojis?|ads?|banners?)/", full, re.I):
                continue
            if full not in urls:
                urls.append(full)
    return urls


def image_urls_allowed(urls: list[str]) -> list[str]:
    return [u for u in urls if not re.search(r"/storage/members/|avatar|logo|/(?:icons?|emojis?|ads?|banners?)/", u, re.I)]


def _ancestors(el: Tag):
    while el is not None:
        yield el
        el = el.parent


def _inside(node: Tag, container: Tag) -> bool:
    """node is container or one of its descendants (identity, not bs4 equality)."""
    return any(a is container for a in _ancestors(node))


def split_stem(card: Tag, options: list[Option]) -> tuple[Tag, int | None]:
    """Copy of the card holding only what precedes the options, plus the question number."""
    first, lines_only = options[0].el, options[0].el is None
    if first is not None:
        # climb to the child of the options' common parent, so wrappers and badges go too
        common = next(a for a in _ancestors(first.parent)
                      if all(o.el is None or _inside(o.el, a) for o in options))
        while first.parent is not common and first is not card:
            first = first.parent
        first["data-first"] = "1"
    clone = copy.copy(card)
    if first is not None:
        del first["data-first"]
        node = clone if clone.get("data-first") else clone.find(attrs={"data-first": "1"})
        if node is clone:
            clone.clear()
        else:
            target = node
            while node is not clone:
                for sibling in list(node.next_siblings):
                    sibling.extract()
                node = node.parent
            target.extract()

    number = None
    if match := re.search(r"\bquestion\s*(\d{1,4})\b", node_text(clone), re.I):
        number = int(match.group(1))
    doomed = []
    for el in clone.find_all(True):
        text = node_text(el).replace("\n", " ")
        if el.name == "img":
            continue
        if el.name in ("button", "form") or (el.name == "a" and DETAIL_PATH.match(urlsplit(el.get("href", "")).path)):
            doomed.append(el)
        elif text and not el.find("img") and (
                LABEL.match(text) or CHROME_TEXT.fullmatch(text) or BADGE_STRING.match(text) or re.fullmatch(r"question\s*\d+[.:)]?", text, re.I)):
            doomed.append(el)
        elif number is None and (re.fullmatch(r"\d{1,3}[.)]", text) or (
                re.fullmatch(r"\d{1,3}", text) and node_text(clone).split("\n")[0] == text)):
            number = int(text.rstrip(".)"))
            doomed.append(el)
    for el in doomed:
        el.extract()
    if lines_only:  # cut the text at the first option line
        lines = node_text(clone).split("\n")
        cut = next((i for i, line in enumerate(lines)
                    if (m := PUNCT_MARKER.match(line)) and m.group(1).upper() == "A"), len(lines))
        clone = BeautifulSoup("<div></div>", "lxml").div
        for i, line in enumerate(lines[:cut]):
            if i:
                clone.append(BeautifulSoup("<br/>", "lxml").br)
            clone.append(line)
    return clone, number


def option_texts(question: Question, options: list[Option], base_url: str) -> None:
    """Set options; a picture option keeps the link to its own image."""
    question.options = {}
    question.labels = "".join(o.printed for o in options)
    for o in options:
        pictures = image_urls([o.el], base_url) if o.el is not None else []
        tags = " ".join(f"[image: {u}]" for u in pictures)
        question.options[o.letter] = f"{o.text.replace('[image]', '').strip()} {tags}".strip() or "[image]"
        question.images += [u for u in pictures if u not in question.images]


def fill_question(question: Question, card: Tag, options: list[Option], base_url: str) -> None:
    """Listing card: only good for the label, number and options (no real stem there)."""
    stem, number = split_stem(card, options)
    question.number = number or question.number
    question.text = node_text(stem)
    question.images = []
    option_texts(question, options, base_url)


def detail_url(href: str, page_url: str, subject: str) -> str | None:
    """Canonical /classroom/<subject>/<id> (query string dropped), or None."""
    full = urljoin(page_url, href)
    match = DETAIL_PATH.match(urlsplit(full).path)
    if on_site(full) and match and match.group(1).lower() == subject:
        return f"{ROOT}/{subject}/{match.group(2)}"
    return None


@dataclass
class Listing:
    links: list[str]
    questions: list[Question]
    max_page: int | None
    suspicious: bool


def parse_listing(html: str, page_url: str, subject: str) -> Listing:
    soup = BeautifulSoup(html, "lxml")
    anchors: dict[str, Tag] = {}
    for a in soup.find_all("a", href=True):
        if url := detail_url(a["href"], page_url, subject):
            anchors.setdefault(url, a)

    questions = []
    for url, anchor in anchors.items():
        card, node = None, anchor.parent
        while node is not None and node.name not in ("body", "html", "[document]"):
            ids = {u for a in node.find_all("a", href=True) if (u := detail_url(a["href"], page_url, subject))}
            if len(ids) > 1:
                break
            if find_options(node):
                if find_label(node):
                    card = node
                    break
                if card is None:
                    card = node
            node = node.parent
        options = find_options(card) if card is not None else []
        if not options:
            log.warning("Skipping listing card with no options: %s", url)
            continue
        question = Question(url)
        if label := find_label(card):
            question.exam, question.year = label[0], label[1]
        fill_question(question, card, options, page_url)
        for node in list(_ancestors(card))[1:3]:  # number badge may sit just outside the card
            ids = {u for a in node.find_all("a", href=True) if (u := detail_url(a["href"], page_url, subject))}
            if question.number is None and len(ids) == 1 and (
                    match := re.match(r"(?:question\s*)?(\d{1,3})[.)]?\n", node_text(node), re.I)):
                question.number = int(match.group(1))
        questions.append(question)

    pages = []
    for a in soup.find_all("a", href=True):
        parts = urlsplit(urljoin(page_url, a["href"]))
        if parts.path.rstrip("/") == f"/classroom/{subject}":
            pages += [int(p) for p in parse_qs(parts.query).get("page", []) if p.isdigit()]
    for box in soup.find_all(class_=re.compile("pagination", re.I)):
        pages += [int(t) for t in box.stripped_strings if re.fullmatch(r"\d{1,4}", t)]

    # No question links but question-like content means the selectors broke, not an empty year.
    suspicious = not anchors and bool(find_label(soup) and find_options(soup))
    return Listing(list(anchors), questions, max(pages) if pages else None, suspicious)


NOISE = re.compile(r"breadcrumb|comment|discussion|disqus|sidebar|advert|quick-?questions?|related", re.I)
BOILERPLATE = re.compile(
    r"get myschool.?s detailed ai explanation|video explanation|no video available|"
    r"view (?:explanation|answer)[^\n]*|explanation\s*&\s*discuss[^\n]*|report (?:an )?(?:error|question)[^\n]*", re.I)
EXPLAIN_HEADING = re.compile(r"(?:detailed )?(?:explanation|solution)s?\s*:?", re.I)


def strip_noise(soup: BeautifulSoup) -> None:
    """Remove menus, ads and user comments. Comments must never become options or explanations."""
    def protected(el: Tag) -> bool:
        return el.name in ("html", "body", "main", "h1") or el.find("h1") is not None \
            or el.find(string=BADGE_STRING) is not None

    for el in soup.find_all(True):
        if getattr(el, "decomposed", False) or protected(el):
            continue
        marker = " ".join(el.get("class", [])) + " " + str(el.get("id", ""))
        if el.name in ("style", "nav", "header", "footer", "iframe", "noscript") or NOISE.search(marker) \
                or (el.name == "script" and not str(el.get("type", "")).startswith("math/tex")) \
                or (el.name == "form" and el.find("textarea")):
            el.decompose()
    # Headings such as "Discussions (298)" or "Quick Questions": drop them and all that follows.
    for el in soup.find_all(["h1", "h2", "h3", "h4", "h5", "h6", "div", "p", "span"]):
        if getattr(el, "decomposed", False) or el.find(string=BADGE_STRING):
            continue
        if re.fullmatch(r"(?:\d+\s*)?(?:discussions?|comments?)(?:\s*\(?\d+\)?)?|quick questions|post your contribution",
                        node_text(el), re.I):
            node = el
            while node is not None and node.name not in ("body", "main", "html"):
                for sibling in list(node.next_siblings):
                    if isinstance(sibling, Tag) and not sibling.find(string=BADGE_STRING):
                        sibling.decompose()
                node = node.parent
            el.decompose()


def option_rows(options: list[Option]) -> list[tuple[str, Tag]]:
    """Each option's whole row: its highest ancestor that holds no other option."""
    rows = []
    for o in options:
        if o.el is None:
            continue
        row = o.el
        while row.parent is not None and not any(
                x is not o and x.el is not None and _inside(x.el, row.parent) for x in options):
            row = row.parent
        rows.append((o.letter, row))
    return rows


def split_badge_letter(string, rows) -> NavigableString | None:
    """The lone 'b' that follows a 'Correct Option' string in a different element."""
    if BADGE_LETTER.fullmatch(str(string)) or any(_inside(string.parent, row) for _, row in rows):
        return None  # letter already present, or the next letter belongs to another option
    for nxt in string.next_elements:
        if isinstance(nxt, NavigableString) and not isinstance(nxt, PreformattedString) and nxt.strip():
            return nxt if LONE_LETTER.fullmatch(str(nxt)) else None
    return None


def badge_letter(soup: Tag, rows) -> str | None:
    for string in soup.find_all(string=BADGE_STRING):
        if letter := split_badge_letter(string, rows):
            return LONE_LETTER.fullmatch(str(letter)).group(1).upper()
        for node in (string, string.parent, string.parent.parent):
            text = str(node) if isinstance(node, NavigableString) else node_text(node)
            if match := BADGE_LETTER.fullmatch(text.replace("\n", " ")):
                return match.group(1).upper()
    return None


def find_answer(options: list[Option], soup: Tag) -> str | None:
    """Green row first, then a lone <svg> tick, then the badge. A blank beats a wrong key."""
    rows = option_rows(options)

    def rows_with(pattern) -> list[str]:
        return [letter for letter, row in rows
                if any(pattern.match(c) for el in [row, *row.find_all(True)] for c in el.get("class", []))]

    marked = rows_with(GREEN_CLASS) or rows_with(re.compile(r"(?:is-)?correct(?:[-_](?:option|answer))?$", re.I))
    if len(marked) != 1:
        marked = [letter for letter, row in rows if row.name == "svg" or row.find("svg") is not None]
    visual = marked[0] if len(marked) == 1 else None
    badge = badge_letter(soup, rows)
    if badge:
        hits = [o.letter for o in options if o.printed == badge]
        if len(hits) != 1 and visual and hits and visual not in hits:
            log.warning("Highlighted option %s disagrees with badge; leaving answer blank", visual)
            return None
        badge = hits[0] if len(hits) == 1 else None  # two rows share the label: it cannot decide
    if visual and badge and visual != badge:
        log.warning("Highlighted option %s disagrees with badge %s; leaving answer blank", visual, badge)
        return None
    if visual or badge:
        return visual or badge
    inside = [letter for letter, row in rows if row.find(string=BADGE_STRING)]
    return inside[0] if len(inside) == 1 else None


def strip_badges(soup: Tag, rows) -> None:
    """Remove 'Correct Option b' so it never becomes explanation or context text."""
    for string in soup.find_all(string=BADGE_STRING):
        if string.parent is not None and (letter := split_badge_letter(string, rows)):
            letter.extract()
        if string.parent is None or string.parent.name in ("html", "body", "main", "[document]"):
            string.extract()
            continue
        node = string.parent
        while node.parent is not None and node.parent.name not in ("html", "body", "main") \
                and BADGE_LETTER.fullmatch(node_text(node.parent).replace("\n", " ")):
            node = node.parent
        # "Correct Option <b>b</b>" goes as one unit; never delete an element holding anything else
        text = node_text(node).replace("\n", " ")
        if BADGE_LETTER.fullmatch(text) or BADGE_STRING.match(text):
            node.extract()
        else:
            string.extract()


def is_header(node: Tag) -> bool:
    """The small subject + exam-year row above a question."""
    text = node_text(node)
    return len(text) < 120 and any(LABEL.match(line.strip()) for line in text.split("\n"))


def text_above(node: Tag) -> list[str]:
    """Lines shown before the heading (book title, instruction, passage)."""
    lines: list[str] = []
    while node is not None and node.name not in ("main", "body", "html"):
        for sibling in node.previous_siblings:
            if not isinstance(sibling, Tag) or sibling.name in ("script", "a") or is_header(sibling):
                continue
            linked = " ".join(node_text(a) for a in sibling.find_all("a"))
            text = node_text(sibling)
            if text and len(linked) < len(text) * 0.6:  # skip link menus
                lines = text.split("\n") + lines
        node = node.parent
    return lines


def context_lines(lines: list[str], subject: str, keep_images: bool = False) -> str:
    name = subject.replace("-", " ")
    return "\n".join(
        line.strip() for line in lines
        if line.strip() not in (("",) if keep_images else ("", "[image]")) and line.strip().lower() != name
        and not LABEL.match(line.strip()) and not CHROME_TEXT.fullmatch(line.strip())
        and not PAGE_TITLE.search(line) and not re.fullmatch(r"\s*(?:question\s*)?\d+[.):]?\s*", line, re.I))


def find_explanation(soup: BeautifulSoup) -> list:
    for el in soup.find_all(class_=re.compile(r"explanation|solution", re.I)) + \
            soup.find_all(id=re.compile(r"explanation|solution", re.I)):
        marker = " ".join(el.get("class", [])) + str(el.get("id", ""))
        if el.name in ("a", "button") or re.search("video|btn|button", marker, re.I):
            continue
        if BOILERPLATE.sub("", node_text(el)).strip(" :\n").lower() not in ("", "explanation"):
            return [el]
    for heading in soup.find_all(["h2", "h3", "h4", "h5", "h6", "strong", "b"]):
        if EXPLAIN_HEADING.fullmatch(node_text(heading)):
            anchor = heading
            if heading.name in ("strong", "b") and not any(
                    str(s).strip() if isinstance(s, NavigableString) else True for s in heading.next_siblings):
                anchor = heading.parent
            following = []
            for sibling in anchor.next_siblings:
                if isinstance(sibling, Tag) and re.fullmatch(r"h[1-6]", sibling.name):
                    break
                following.append(sibling)
            if BOILERPLATE.sub("", " ".join(node_text(s) for s in following)).strip():
                return following
    return []


def parse_detail(html: str, url: str) -> tuple[Question, Tag | None]:
    """Returns the question and the element that held the options (for diagnostics)."""
    soup = BeautifulSoup(html, "lxml")
    subject = urlsplit(url).path.strip("/").split("/")[1]
    question = Question(url)
    for a in soup.find_all("a", href=True):
        query = parse_qs(urlsplit(a["href"]).query)
        if query.get("exam_type") and query.get("exam_year", [""])[0].isdigit():
            question.exam = query["exam_type"][0].lower()
            question.year = int(query["exam_year"][0])
            break
    strip_noise(soup)
    if label := find_label(soup):  # the label on the page beats any link
        question.exam, question.year = label[0], label[1]

    heading = soup.find("h1")
    block, options = None, []
    for node in (_ancestors(heading.parent) if heading is not None else []):
        if node.name in ("html", "[document]"):
            break
        options = find_options(node)
        if options:
            block = node
            break
    if block is None:
        return question, None

    question.answer = find_answer(options, soup)
    option_texts(question, options, url)
    if question.answer not in question.options:
        question.answer = None
    strip_badges(soup, option_rows(options))

    above_options, question.number = split_stem(block, options)
    stem = above_options.find("h1")
    if stem is not None:
        # The site writes <h1><p>...</p></h1>; lxml closes the h1 early, leaving the text after it.
        parts = [stem, *stem.next_siblings]
        tags = [n for n in parts if isinstance(n, Tag)]
        lines = []
        for node in parts:
            if isinstance(node, Tag):
                lines += node_text(node).split("\n")
            elif not isinstance(node, PreformattedString):
                lines.append(str(node))
        lines = context_lines(lines, subject, keep_images=True).split("\n")
        context = context_lines(text_above(stem), subject).split("\n")
        if len(lines) > 1 and BOOK_HEADER.fullmatch(lines[0]):
            context.append(lines.pop(0))
        text = "\n".join(line for line in lines if line)
        if not text.replace("[image]", "").strip():
            text = ""  # picture-only question
        if BOOK_HEADER.fullmatch(text):
            text, tags = "", []  # only a book title: the real question is missing
        pictures = image_urls(tags, url)
        question.text = text
        question.context = "\n".join(line for line in context if line)
        if text or pictures:
            question.html = clean_html(parts if tags else [], url)
            question.images += [u for u in pictures if u not in question.images]

    nodes = find_explanation(soup)
    if nodes:
        text = BOILERPLATE.sub("", "\n".join(node_text(n) for n in nodes))
        text = re.sub(r"\n{2,}", "\n", text).strip(" :\n")
        text = re.sub(r"^(?:detailed )?(?:explanation|solution)\s*:?\s*\n?", "", text, flags=re.I).strip()
        if text and not LONE_LETTER.fullmatch(text):
            question.explanation = text
            question.explanation_html = BOILERPLATE.sub("", clean_html(nodes, url))
            question.images += [u for u in image_urls(nodes, url) if u not in question.images]
            if not question.answer and (match := CORRECT_LETTER.search(text)):
                letter = match.group(1).upper()
                question.answer = letter if letter in question.options else None
    return question, block


def has_stem(q: Question) -> bool:
    return bool(q.text.replace("[image]", "").strip() or "<img" in q.html)


# ---------------------------------------------------------------- images
def process_image(data: bytes) -> tuple[bytes, str, str, int | None, int | None]:
    """Downscale to 1280px wide; return (bytes, extension, mime, width, height)."""
    if b"<svg" in data[:500].lower():
        return data, "svg", "image/svg+xml", None, None
    image = Image.open(io.BytesIO(data))
    source = image.format
    image = ImageOps.exif_transpose(image)
    resized = image.width > 1280
    if resized:
        if image.mode in ("P", "1"):
            image = image.convert("RGBA")
        image = image.resize((1280, max(1, round(image.height * 1280 / image.width))), Image.LANCZOS)
    out = io.BytesIO()
    if source == "JPEG":
        image.convert("RGB").save(out, "JPEG", quality=85, optimize=True)
        ext, mime = "jpg", "image/jpeg"
    else:
        if image.mode not in ("RGB", "RGBA", "L", "LA", "P", "1"):
            image = image.convert("RGBA")
        image.save(out, "PNG", optimize=True)
        ext, mime = "png", "image/png"
    result = out.getvalue()
    if not resized and source in ("JPEG", "PNG") and len(data) <= len(result):
        result = data
    return result, ext, mime, image.width, image.height


# ---------------------------------------------------------------- hashing
def normalise(text: str) -> str:
    text = unicodedata.normalize("NFKC", text or "").casefold()
    return re.sub(r"\s+", " ", text).strip(" .:?…_")


def sha(*parts: str) -> str:
    return hashlib.sha256("\x1f".join(parts).encode()).hexdigest()


# ---------------------------------------------------------------- pipeline
class SelectorDrift(Exception):
    pass


def subject_slugs(html: str) -> list[str]:
    slugs: list[str] = []
    for a in BeautifulSoup(html, "lxml").find_all("a", href=True):
        full = urljoin(ROOT, a["href"])
        match = re.fullmatch(r"/classroom/([a-z0-9-]+)/?", urlsplit(full).path)
        if on_site(full) and match and not urlsplit(full).query:
            slug = match.group(1)
            if slug not in NOT_SUBJECTS and slug not in slugs and not slug.isdigit():
                slugs.append(slug)
    return slugs


class Archiver:
    def __init__(self, cfg: Config, conn: sqlite3.Connection, store, fetcher):
        self.cfg, self.db, self.store, self.http = cfg, conn, store, fetcher
        self.pages = self.added = self.uploaded = self.errors = 0
        self.answer_pages: list[int] = []   # question pages this run that had no answer
        self.answers_found = 0
        self.stop_reason: str | None = None
        self.started = now()

    # -- discovery
    def seed(self) -> None:
        """Read subject links from /classroom, then queue one JAMB listing per subject-year."""
        slugs = subject_slugs(self.http.get(ROOT).text)
        if not slugs:
            raise SystemExit("No subject links found on /classroom. Run diagnostic mode.")
        if unknown := set(self.cfg.subjects) - set(slugs):
            log.warning("Unknown subject slugs ignored: %s", ", ".join(sorted(unknown)))
        order = {s: i for i, s in enumerate(self.cfg.priority_subjects)}
        for position, slug in enumerate(slugs):
            if self.cfg.subjects and slug not in self.cfg.subjects:
                continue
            rank = order.get(slug, len(order) + position)
            add_link(self.db, f"{ROOT}/{slug}", "subject", ROOT, slug, status="done")
            for year in range(self.cfg.year_to, self.cfg.year_from - 1, -1):  # newest first
                url = f"{ROOT}/{slug}?{urlencode({'exam_type': 'jamb', 'exam_year': year})}"
                priority = rank * 1000 + (2100 - year)
                add_link(self.db, url, "year_page", f"{ROOT}/{slug}", slug, year, priority)
                self.db.execute("UPDATE discovered_links SET priority=? WHERE url=?", (priority, url))
        log.info("%d subjects on site", len(slugs))
        self.db.commit()

    def apply_resets(self) -> None:
        if self.db.execute("PRAGMA user_version").fetchone()[0] < PARSER_VERSION:
            count = self.db.execute("UPDATE discovered_links SET status='pending', attempts=0 "
                                    "WHERE link_type='question_page' AND status!='skipped'").rowcount
            self.db.execute(f"PRAGMA user_version = {PARSER_VERSION}")
            log.info("Parser updated: %d question pages queued to be fetched again", count)
        if self.cfg.refresh:  # look for newly added questions
            self.db.execute("UPDATE discovered_links SET status='pending', attempts=0 WHERE link_type='year_page'")
        if self.cfg.retry_failed:
            self.db.execute("UPDATE discovered_links SET status='pending', attempts=0 WHERE status='failed'")
        if self.cfg.reparse_missing:
            self.db.execute(
                "UPDATE discovered_links SET status='pending', attempts=0 WHERE link_type='question_page' "
                "AND url IN (SELECT source_url FROM questions WHERE correct_answer IS NULL)")
        self.db.commit()

    def next_link(self):
        sql = ("SELECT * FROM discovered_links WHERE link_type IN ('year_page','question_page') AND "
               "(status='pending' OR (status='failed' AND attempts < ? AND processed_at < ?))")
        args: list = [self.cfg.max_attempts, self.started]
        if self.cfg.subjects:
            sql += f" AND subject IN ({','.join('?' * len(self.cfg.subjects))})"
            args += self.cfg.subjects
        sql += " ORDER BY link_type='year_page', status='failed', priority, id LIMIT 1"
        return self.db.execute(sql, args).fetchone()

    def mark(self, row_id: int, status: str, error: str | None = None, count: int = 1) -> None:
        self.db.execute(
            "UPDATE discovered_links SET status=?, last_error=?, attempts=attempts+?, processed_at=? WHERE id=?",
            (status, error, count, now(), row_id))

    # -- storing
    def upsert(self, q: Question, subject: str, year: int | None) -> int:
        """Insert or refresh one occurrence from its question page."""
        old = self.db.execute("SELECT * FROM questions WHERE source_url=?", (q.url,)).fetchone()
        stamp = now()
        if old is None:
            self.db.execute("INSERT INTO questions(source_url,source_site,exam,subject,year,created_at,updated_at) "
                            "VALUES(?,?,?,?,?,?,?)", (q.url, SITE, "JAMB", subject, q.year or year, stamp, stamp))
            old = self.db.execute("SELECT * FROM questions WHERE source_url=?", (q.url,)).fetchone()
            self.added += 1
        new: dict[str, object] = {
            "updated_at": stamp, "year": q.year or year, "question_number": q.number,
            "question_text": q.text, "question_html_cleaned": q.html, "context_text": q.context or None,
            "correct_answer": q.answer, "explanation": q.explanation or None,
            "explanation_html_cleaned": q.explanation_html or None,
            **{f"option_{c}": q.options.get(c.upper()) for c in "abcde"}}
        sets = ", ".join(f"{k}=?" for k in new)
        self.db.execute(f"UPDATE questions SET {sets} WHERE id=?", (*new.values(), old["id"]))
        self.rehash(old["id"])
        return old["id"]

    def rehash(self, qid: int) -> None:
        row = self.db.execute("SELECT * FROM questions WHERE id=?", (qid,)).fetchone()
        options = sorted(normalise(row[f"option_{c}"]) for c in "abcde" if row[f"option_{c}"])
        stem = normalise(row["question_text"])
        images = sorted(r[0] for r in self.db.execute("SELECT sha256 FROM images WHERE question_id=?", (qid,)))
        content = sha(stem, normalise(row["context_text"]), *options)
        # Image hashes stop two different diagram questions with the same wording being grouped.
        real_stem = stem.replace("[image]", "").strip()
        group = sha(content, *images) if (real_stem or images) else None
        self.db.execute("UPDATE questions SET content_hash=?, duplicate_group_hash=? WHERE id=?", (content, group, qid))

    def link_duplicates(self) -> None:
        self.db.execute("UPDATE questions SET canonical_question_id = CASE WHEN duplicate_group_hash IS NULL THEN id "
                        "ELSE (SELECT MIN(x.id) FROM questions x WHERE x.duplicate_group_hash = "
                        "questions.duplicate_group_hash) END")
        self.db.commit()

    def save_images(self, qid: int, q: Question) -> str | None:
        """Upload new images. Returns an error string if any could be retried later."""
        retry_error = None
        stored_keys: dict[str, str] = {}
        earlier = self.db.execute("SELECT question_html_cleaned FROM questions WHERE id=?", (qid,)).fetchone()[0]
        in_html = [u.replace("&amp;", "&") for u in re.findall(r'<img[^>]+src="(https?://[^"]+)"', earlier or "")]
        for original in dict.fromkeys([*q.images, *image_urls_allowed(in_html)]):
            label = original if not original.startswith("data:") else "data:" + sha(original)
            row = self.db.execute("SELECT * FROM images WHERE original_url=? LIMIT 1", (label,)).fetchone()
            try:
                if row:
                    info = (row["sha256"], row["b2_key"], row["width"], row["height"], row["bytes"], row["mime_type"])
                else:
                    used = self.db.execute("SELECT COALESCE(SUM(bytes),0) FROM "
                                           "(SELECT DISTINCT sha256, bytes FROM images)").fetchone()[0]
                    if used >= self.cfg.max_image_mb * 1_000_000:
                        raise FetchError("image storage budget reached")
                    if original.startswith("data:"):
                        raw = base64.b64decode(original.split(",", 1)[1])
                    else:
                        raw = self.http.get(original).content
                    if len(raw) > 15_000_000:
                        raise FetchError("image larger than 15 MB", permanent=True)
                    data, ext, mime, width, height = process_image(raw)
                    digest = hashlib.sha256(data).hexdigest()
                    key = f"images/{digest}.{ext}"
                    if not self.store.exists(key):
                        self.store.put_bytes(key, data, mime)
                        self.uploaded += 1
                    info = (digest, key, width, height, len(data), mime)
                self.db.execute(
                    "INSERT OR IGNORE INTO images(question_id,sha256,original_url,b2_key,width,height,bytes,"
                    "mime_type,created_at) VALUES(?,?,?,?,?,?,?,?,?)", (qid, info[0], label, *info[1:], now()))
                stored_keys[original] = info[1]
            except FetchError as exc:
                log.warning("Image %s: %s", label[:120], exc)
                if not exc.permanent:
                    retry_error = f"image: {exc}"
            except Exception as exc:  # broken image or upload hiccup
                log.warning("Image %s: %s", label[:120], exc)
                retry_error = f"image: {type(exc).__name__}: {exc}"
        # Point the cleaned HTML and picture options at the archived copies.
        fields = ["question_html_cleaned", "explanation_html_cleaned", *[f"option_{c}" for c in "abcde"]]
        row = self.db.execute(f"SELECT {','.join(fields)} FROM questions WHERE id=?", (qid,)).fetchone()
        values = list(row)
        for url, key in stored_keys.items():
            values = [v.replace(url.replace("&", "&amp;"), key).replace(url, key) if v else v for v in values]
        keys = [r[0] for r in self.db.execute(
            "SELECT DISTINCT b2_key FROM images WHERE question_id=? ORDER BY b2_key", (qid,))]
        sets = ", ".join(f"{f}=?" for f in fields)
        self.db.execute(f"UPDATE questions SET {sets}, image_keys=? WHERE id=?", (*values, json.dumps(keys), qid))
        self.rehash(qid)
        return retry_error

    # -- page handlers
    def handle_listing(self, row) -> None:
        url, subject, year = row["url"], row["subject"], row["year"]
        page = int(parse_qs(urlsplit(url).query).get("page", ["1"])[0])
        listing = parse_listing(self.http.get(url).text, url, subject)
        if listing.suspicious:
            raise SelectorDrift("page shows questions but no question links were recognised")
        if not listing.links:
            self.mark(row["id"], "done", "no questions listed")
            return
        parsed = {q.url: q for q in listing.questions}
        fresh_elsewhere = False
        for link in listing.links:
            known = self.db.execute("SELECT parent_url FROM discovered_links WHERE url=?", (link,)).fetchone()
            fresh_elsewhere |= known is None or known["parent_url"] == url
            q = parsed.get(link)
            if q and q.exam and q.exam not in JAMB_EXAMS:
                add_link(self.db, link, "question_page", url, subject, q.year, status="skipped")
                continue
            add_link(self.db, link, "question_page", url, subject, (q.year if q else None) or year, row["priority"])
        more = page < listing.max_page if listing.max_page else len(listing.links) >= 5  # 5 per page
        # Stop if this page only repeats questions already seen on another page.
        if more and fresh_elsewhere and page < 2000:
            nxt = f"{ROOT}/{subject}?{urlencode({'exam_type': 'jamb', 'exam_year': year, 'page': page + 1})}"
            add_link(self.db, nxt, "year_page", url, subject, year, row["priority"])
        self.mark(row["id"], "done")

    def handle_question(self, row) -> None:
        url, subject = row["url"], row["subject"]
        q, _ = parse_detail(self.http.get(url).text, url)
        if q.exam and q.exam not in JAMB_EXAMS:
            self.mark(row["id"], "skipped", f"not JAMB ({q.exam})")
            return
        if not q.options:
            raise SelectorDrift("no options found on question page")
        if not has_stem(q):
            raise SelectorDrift("no question stem in <h1>; not saved")
        qid = self.upsert(q, subject, row["year"])
        image_error = self.save_images(qid, q)
        stored = self.db.execute("SELECT correct_answer FROM questions WHERE id=?", (qid,)).fetchone()[0]
        if stored:
            self.answers_found += 1
        else:
            self.answer_pages.append(row["id"])
        if image_error:
            self.mark(row["id"], "failed", image_error)
        else:
            self.mark(row["id"], "done", None if stored else "no answer found")

    def run(self, checkpoint) -> None:
        deadline = time.monotonic() + self.cfg.max_minutes * 60
        last_save = time.monotonic()
        failures = blocked = drift = 0
        run_id = uuid.uuid4().hex[:12]
        self.db.execute("INSERT INTO run_log(run_id,started_at) VALUES(?,?)", (run_id, self.started))
        try:
            self.apply_resets()
            self.seed()
            while not self.stop_reason and self.pages < self.cfg.max_pages and time.monotonic() < deadline:
                row = self.next_link()
                if row is None:
                    break
                try:
                    self.pages += 1
                    (self.handle_listing if row["link_type"] == "year_page" else self.handle_question)(row)
                    failures = blocked = drift = 0
                except FetchError as exc:
                    self.errors += 1
                    log.warning("%s: %s", row["url"], exc)
                    if exc.permanent:
                        self.mark(row["id"], "skipped", str(exc))
                    else:  # a block is not the URL's fault, so do not use up an attempt
                        self.mark(row["id"], "failed", str(exc), count=0 if exc.blocked else 1)
                        failures += 1
                        blocked += exc.blocked
                    if blocked >= 3 or failures >= 6:
                        self.stop_reason = "site is refusing or failing requests; stopping to be polite"
                except SelectorDrift as exc:
                    self.errors += 1
                    drift += 1
                    log.warning("%s: %s", row["url"], exc)
                    self.mark(row["id"], "failed", str(exc))
                    if drift >= 10:
                        self.stop_reason = "parser failed on 10 pages in a row; run diagnostic mode"
                except Exception as exc:
                    self.errors += 1
                    log.exception("Error on %s", row["url"])
                    self.mark(row["id"], "failed", f"{type(exc).__name__}: {exc}")
                self.db.commit()
                if len(self.answer_pages) >= 25 and not self.answers_found:
                    self.stop_reason = "no answers found on 25 question pages; run diagnostic mode"
                    self.db.executemany("UPDATE discovered_links SET status='pending', attempts=0 WHERE id=?",
                                        [(i,) for i in self.answer_pages])
                if self.pages % 25 == 0:
                    log.info("pages=%d new=%d images=%d errors=%d", self.pages, self.added, self.uploaded, self.errors)
                if time.monotonic() - last_save > self.cfg.checkpoint_minutes * 60:
                    checkpoint()
                    last_save = time.monotonic()
        except FetchError as exc:
            self.stop_reason = f"could not start: {exc}"
        finally:
            self.link_duplicates()
            self.db.execute("UPDATE run_log SET finished_at=?, pages_processed=?, questions_added=?, "
                            "images_uploaded=?, errors=?, notes=? WHERE run_id=?",
                            (now(), self.pages, self.added, self.uploaded, self.errors, self.stop_reason, run_id))
            self.db.commit()

    def remaining(self) -> int:
        return self.db.execute(
            "SELECT COUNT(*) FROM discovered_links WHERE link_type IN ('year_page','question_page') AND "
            "(status='pending' OR (status='failed' AND attempts < ?))", (self.cfg.max_attempts,)).fetchone()[0]


# ---------------------------------------------------------------- diagnostic mode
def skeleton(node: Tag, limit: int = 60) -> str:
    """Tag/class outline with very short text: enough to tune selectors."""
    lines: list[str] = []

    def walk(el, depth):
        if len(lines) >= limit:
            return
        own = " ".join(s.strip() for s in el.find_all(string=True, recursive=False)
                       if s.strip() and not isinstance(s, PreformattedString))[:25]
        classes = ".".join(el.get("class", []))
        lines.append(f"{'  ' * depth}<{el.name}{'.' + classes if classes else ''}> {own}")
        for child in el.find_all(True, recursive=False):
            walk(child, depth + 1)

    walk(node, 0)
    return "\n".join(lines)


def show(q: Question) -> None:
    """Truncated on purpose: Actions logs of a public repository are public."""
    short = lambda s: (s or "")[:60].replace("\n", " ")
    print(json.dumps({"url": q.url, "exam": q.exam, "year": q.year, "number": q.number,
                      "text": short(q.text), "context": short(q.context), "options": {k: short(v) for k, v in q.options.items()},
                      "site_labels": q.labels, "answer": q.answer, "explanation": short(q.explanation),
                      "images": [u[:100] for u in q.images]}, indent=2, ensure_ascii=False))


def diagnostic(cfg: Config, fetcher) -> int:
    default = [f"{ROOT}/biology?exam_type=jamb&exam_year=1978",
               f"{ROOT}/english-language?exam_type=jamb&exam_year=2010",
               f"{ROOT}/biology/78232", f"{ROOT}/biology/55933", f"{ROOT}/biology/47471"]
    targets = [u.strip() for u in os.getenv("DIAGNOSTIC_URLS", "").split(",") if u.strip()] or default
    fetcher.load_robots()
    ok = True
    slugs = subject_slugs(fetcher.get(ROOT).text)
    print(f"subjects found on /classroom: {len(slugs)}: {', '.join(slugs)}")
    for url in targets:
        print(f"\n===== {url}")
        if not on_site(url) or len(urlsplit(url).path.strip("/").split("/")) < 2:
            print("skipped: not a myschool.ng subject or question URL")
            continue
        subject = urlsplit(url).path.strip("/").split("/")[1]
        detail = url
        if not DETAIL_PATH.match(urlsplit(url).path):
            html = fetcher.get(url).text
            listing = parse_listing(html, url, subject)
            print(f"question links: {len(listing.links)}, cards parsed: {len(listing.questions)}, "
                  f"max page: {listing.max_page}")
            print("(listing pages have no question stems; that is normal)")
            if not listing.links or not listing.questions:
                ok = False
                soup = BeautifulSoup(html, "lxml")
                print("--- outline of listing page\n" + skeleton(soup.find("main") or soup.body or soup, 90))
            if not listing.links:
                continue
            detail = listing.links[0]
        print(f"----- question page {detail}")
        page = fetcher.get(detail).text
        q, block = parse_detail(page, detail)
        show(q)
        if badge := BeautifulSoup(page, "lxml").find(string=BADGE_STRING):
            print("--- outline around the answer badge\n" + skeleton(badge.parent.parent, 20))
        shared = len(set(q.labels)) < len(q.labels)
        if shared and not q.answer:
            print("note: two options share a label and the page does not show which is right; answer left blank")
        passed = bool(len(q.options) >= 4 and (q.answer or shared) and has_stem(q))
        print("page check:", "ok" if passed else "FAILED")
        ok &= passed
        if block is not None:
            print("--- outline around the options\n" + skeleton(block.parent or block))
        elif not passed:
            soup = BeautifulSoup(page, "lxml")
            print("--- outline of question page\n" + skeleton(soup.find("main") or soup.body or soup, 90))
    print("\nRESULT:", "looks good" if ok else "NEEDS TUNING (paste this log back for selector fixes)")
    return 0 if ok else 1


# ---------------------------------------------------------------- main
def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = Config()
    fetcher = Fetcher(cfg)
    if _flag("DIAGNOSTIC_MODE"):
        return diagnostic(cfg, fetcher)

    store = make_store()
    forced = cfg.refresh or cfg.retry_failed or cfg.reparse_missing
    state_file = Path("state.json")
    if not forced and store.get(STATE_KEY, state_file):
        state = json.loads(state_file.read_text())
        if state.get("complete") and state.get("fingerprint") == cfg.fingerprint():
            log.info("Archive already complete. Use refresh or retry_failed to run again.")
            return 0  # skips the database download, saving quota

    DB_FILE.unlink(missing_ok=True)
    log.info("Existing database downloaded" if fetch_database(store) else "No database yet; creating one")
    conn = open_db()
    archiver = Archiver(cfg, conn, store, fetcher)

    def stop(signum, _frame):
        archiver.stop_reason = f"signal {signum}"

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    def checkpoint():
        save_database(store, conn, cfg.keep_db_versions)

    try:
        fetcher.load_robots()
        archiver.run(checkpoint)
    finally:
        checkpoint()

    left = archiver.remaining()
    complete = left == 0 and archiver.stop_reason is None
    store.put_bytes(STATE_KEY, json.dumps({"complete": complete, "fingerprint": cfg.fingerprint(),
                                           "updated_at": now()}).encode(), "application/json")
    store.prune_versions(STATE_KEY, 1)
    log.info("Run done: pages=%d new_questions=%d images=%d errors=%d queued=%d%s",
             archiver.pages, archiver.added, archiver.uploaded, archiver.errors, left,
             f" | STOPPED: {archiver.stop_reason}" if archiver.stop_reason else "")
    conn.close()
    return 1 if archiver.stop_reason else 0


if __name__ == "__main__":
    sys.exit(main())
