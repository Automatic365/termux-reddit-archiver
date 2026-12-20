#!/usr/bin/env python3
"""One-command Reddit media archive and deduplicator for Termux."""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from pathlib import Path
from typing import Iterator

VERSION = "1.12.2"
USER_AGENT = f"termux-reddit-archive/{VERSION} (personal archival use)"
ARCTIC_SEARCH = "https://arctic-shift.photon-reddit.com/api/posts/search"
PULLPUSH_SEARCH = "https://api.pullpush.io/reddit/search/submission/"
UPDATE_URL = "https://raw.githubusercontent.com/Automatic365/termux-reddit-archiver/main/reddit_archive.py"

# All sources are queried independently. Live Reddit has highest merge priority.
SOURCES = {
    "live_reddit": {"name": "Live Reddit", "page_delay": 1},
    "arctic_shift": {
        "name": "Arctic Shift",
        "url": ARCTIC_SEARCH,
        "params": {"sort": "desc", "limit": "100"},
        "page_delay": 1,
    },
    "pullpush": {
        "name": "PullPush",
        "url": PULLPUSH_SEARCH,
        "params": {"sort": "desc", "sort_type": "created_utc", "size": "100"},
        "page_delay": 4,  # PullPush rate limits at roughly 15 requests per minute
    },
}

# Re-check this far behind the newest known post, to catch posts archived late.
INCREMENTAL_OVERLAP = 3 * 24 * 60 * 60

DEFAULT_MANIFEST_ROOT = Path("/storage/emulated/0/Download/reddit_manifests")
DEFAULT_MEDIA_ROOT = Path("/storage/emulated/0")

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
VIDEO_EXTENSIONS = {".mp4", ".webm", ".mkv", ".mov"}
MEDIA_EXTENSIONS = IMAGE_EXTENSIONS | VIDEO_EXTENSIONS
MIME_EXTENSIONS = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "video/mp4": ".mp4",
}

# HTTP codes indicating the attempted URLs are currently unavailable.
GONE_HTTP_CODES = {404, 410}

# Give up on an item after this many failed runs (connection problems don't count).
MAX_DOWNLOAD_ATTEMPTS = 2

# Post metadata requests fail fast so a hanging source quickly hands over to the next one.
METADATA_TIMEOUT = 30
METADATA_RETRIES = 3

ARCHIVED_STATUSES = {"downloaded", "existing"}
DUPLICATE_STATUSES = {"deleted_exact_duplicate", "deleted_visual_duplicate"}
DEAD_STATUSES = {"permanently_unavailable"}
FAILED_STATUSES = {"failed", "failed_404", "permanently_unavailable"}

# Visual duplicate thresholds: dHash bit difference and aspect ratio tolerance.
VISUAL_HASH_DISTANCE = 4
ASPECT_TOLERANCE = 0.02


def write_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2), encoding="utf-8")
    temporary.replace(path)


def read_json(path: Path, default):
    if not path.is_file():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as error:
        print(f"Could not read {path.name}: {error}", file=sys.stderr)
        return default


def rate_limit_delay(error: urllib.error.HTTPError, default: float = 30) -> float:
    """Seconds to wait after a 429; tolerates missing, decimal or date-valued headers."""
    for header in ("Retry-After", "X-RateLimit-Reset"):
        try:
            return float(error.headers.get(header))
        except (TypeError, ValueError):
            continue
    return default


def request(url: str, retries: int = 5, timeout: float = 60):
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            return urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.HTTPError as error:
            if error.code == 429 and attempt < retries - 1:
                delay = rate_limit_delay(error)
                print(f"Rate limited; waiting {delay:g} seconds", file=sys.stderr)
                time.sleep(min(max(delay, 1), 300))
                continue
            if error.code == 422 and attempt < retries - 1:
                delay = min(5 * (2**attempt), 60)
                time.sleep(delay)
                continue
            if 500 <= error.code < 600 and attempt < retries - 1:
                time.sleep(2**attempt)
                continue
            raise
        except (urllib.error.URLError, TimeoutError):
            if attempt == retries - 1:
                raise
            time.sleep(2**attempt)
    raise RuntimeError("Request failed")


def request_json(url: str):
    with request(url, retries=METADATA_RETRIES, timeout=METADATA_TIMEOUT) as response:
        return json.load(response)


def normalize_post_response(payload) -> list[dict]:
    records = None
    if isinstance(payload, list):
        records = payload
    elif isinstance(payload, dict):
        for key in ("data", "posts", "results"):
            if isinstance(payload.get(key), list):
                records = payload[key]
                break
        if records is None and isinstance(payload.get("data"), dict):
            records = payload["data"].get("children")
    if not isinstance(records, list):
        raise ValueError("Unsupported post response")
    result = []
    for item in records:
        if not isinstance(item, dict) or not isinstance(item.get("data", item), dict):
            raise ValueError("Malformed post record")
        result.append(item.get("data", item))
    return result


def load_saved_posts(destination: Path) -> list[dict]:
    value = read_json(destination, [])
    return [post for post in value if isinstance(post, dict)] if isinstance(value, list) else []


def sort_posts(posts) -> list[dict]:
    return sorted(
        posts,
        key=lambda item: float(item.get("created_utc") or 0),
        reverse=True,
    )


def created(post: dict) -> int | None:
    value = post.get("created_utc")
    return int(float(value)) if value is not None else None


def load_checkpoint(path: Path, saved_posts: list[dict]) -> dict:
    """Per-source crawl state, upgrading the single-source format from v1.7 and earlier."""
    checkpoint = read_json(path, {})
    if not isinstance(checkpoint, dict):
        return {}
    if "complete" in checkpoint or "before" in checkpoint:
        timestamps = [ts for ts in map(created, saved_posts) if ts is not None]
        before = checkpoint.get("before")
        if before is None and not checkpoint.get("complete") and timestamps:
            before = min(timestamps)
        checkpoint = {"arctic_shift": {
            "complete": bool(checkpoint.get("complete")),
            "before": before,
            "newest": max(timestamps) if timestamps else None,
        }}
    return {key: value for key, value in checkpoint.items() if key in SOURCES and isinstance(value, dict)}


def inspect_manifest_history(manifest_dir: Path) -> dict:
    state_file = manifest_dir / "state.json"
    posts_file = manifest_dir / "posts.json"
    checkpoint_file = manifest_dir / "metadata_checkpoint.json"

    saved_posts = load_saved_posts(posts_file)
    state = read_json(state_file, {})
    checkpoint = load_checkpoint(checkpoint_file, saved_posts)

    print(f"--- Manifest Check: {manifest_dir.name} ---")
    if not manifest_dir.exists() or (not state and not saved_posts):
        print("No prior manifest history found. Starting clean session.")
    else:
        downloaded = sum(1 for item in state.values() if item.get("status") in ARCHIVED_STATUSES)
        duplicates = sum(1 for item in state.values() if item.get("status") in DUPLICATE_STATUSES)
        dead = sum(1 for item in state.values() if item.get("status") in DEAD_STATUSES or item.get("status") == "failed_404")
        failed = sum(1 for item in state.values() if item.get("status") == "failed")
        print(f"Manifest Directory: {manifest_dir}")
        print(f"Cached Posts:       {len(saved_posts)}")
        print(f"Manifest History:   {len(state)} total items tracked")
        print(f"  - Archived records (historical): {downloaded}")
        print(f"  - Duplicates:     {duplicates}")
        print(f"  - Dead/404s:      {dead}")
        print(f"  - Transient fail: {failed}")
        for key, source in SOURCES.items():
            if key in checkpoint:
                status = "Complete" if checkpoint[key].get("complete") else "Partial/In-progress"
            else:
                status = "Not used yet"
            print(f"{source['name'] + ':':<20}{status}")
    print("----------------------------------------\n")
    return state


def merge_post(existing: dict | None, incoming: dict, source: str = "") -> dict:
    """Prefer fresh nonempty fields, but never overwrite known live data with an archive.
    Merge dictionaries recursively so missing gallery/video details can be filled in.
    """
    existing = existing or {}
    prefer_existing = existing.get("_archive_live") and source != "live_reddit"

    def merge(base, preferred):
        result = dict(base)
        for key, value in preferred.items():
            if isinstance(value, dict) and isinstance(result.get(key), dict):
                result[key] = merge(result[key], value)
            elif value not in (None, "", [], {}):
                result[key] = value
        return result

    merged = merge(incoming, existing) if prefer_existing else merge(existing, incoming)
    if source == "live_reddit":
        merged["_archive_live"] = True
    return merged


def validate_batch(batch: list[dict], username: str) -> None:
    for post in batch:
        if not isinstance(post, dict) or not post.get("id") or created(post) is None:
            raise ValueError("Malformed post: missing ID or timestamp")
        author = post.get("author")
        if author and str(author).casefold() != username.casefold():
            raise ValueError("Source returned a post by a different author")


def crawl_live(username: str, on_page) -> str:
    """Walk Reddit's public submission listing using native cursor pagination."""
    after = None
    seen = set()
    for _ in range(100):  # public listings are bounded, never promise full history
        query = {"limit": "100", "raw_json": "1", "sort": "new"}
        if after:
            query["after"] = after
        url = "https://www.reddit.com/user/" + urllib.parse.quote(username, safe="") + "/submitted.json?"
        payload = request_json(url + urllib.parse.urlencode(query))
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict) or not isinstance(data.get("children"), list):
            raise ValueError("Unexpected Reddit listing response")
        batch = normalize_post_response(payload)
        validate_batch(batch, username)
        if batch and on_page(batch, None, max(map(created, batch))):
            return "requested limit reached"
        after = data.get("after")
        if not after:
            return "public listing exhausted (Reddit listing limits apply)"
        if not batch or after in seen:
            raise ValueError("Reddit pagination stopped advancing")
        seen.add(after)
        time.sleep(SOURCES["live_reddit"]["page_delay"])
    raise ValueError("Reddit pagination safety limit reached")


def crawl_pullpush(source: dict, username: str, before: int | None, stop_at: int | None,
                   on_page, boundary_ids=None) -> None:
    """PullPush date boundaries are inclusive. Exclude only IDs on the boundary.

    Keep the cursor and exclusions together so a resumed crawl cannot skip posts
    sharing the final timestamp. Reject responses that ignore the requested bounds.
    """
    excluded = set(boundary_ids or ())
    seen = set(excluded)
    while True:
        query = {"author": username, **source["params"]}
        if before is not None:
            query["before"] = str(before)
        if excluded:
            query["exclude_ids"] = ",".join(sorted(excluded))
        batch = normalize_post_response(request_json(source["url"] + "?" + urllib.parse.urlencode(query)))
        if not batch:
            return
        validate_batch(batch, username)
        if before is not None and any(created(post) > before for post in batch):
            raise ValueError("PullPush ignored the requested date boundary; history may be incomplete")
        fresh = {}
        for post in batch:
            post_id = str(post["id"])
            if post_id not in seen:
                fresh[post_id] = post
        if not fresh:
            # A nonempty repeated response is not proof of exhausted history.
            raise ValueError("PullPush ignored boundary exclusions; history may be incomplete")
        batch = list(fresh.values())
        seen.update(fresh)
        oldest = min(map(created, batch))
        at_boundary = {str(post["id"]) for post in batch if created(post) == oldest}
        excluded = (excluded | at_boundary) if oldest == before else at_boundary
        before = oldest
        if on_page(batch, before, max(map(created, batch)), sorted(excluded)):
            return
        if stop_at is not None and oldest < stop_at:
            return
        time.sleep(source["page_delay"])


def crawl_source(source: dict, username: str, before: int | None, stop_at: int | None, on_page,
                 boundary_ids=None) -> None:
    """Page backwards from `before` until history ends, posts reach `stop_at`,
    or `on_page` returns True.

    Raises on request errors and malformed pages, so an outage is never
    mistaken for the end of a user's history.
    """
    if source["name"] == "PullPush":
        return crawl_pullpush(source, username, before, stop_at, on_page, boundary_ids)
    seen: set[str] = set()
    repeated = 0
    while True:
        query = {"author": username, **source["params"]}
        if before is not None:
            query["before"] = str(before)
        batch = normalize_post_response(request_json(source["url"] + "?" + urllib.parse.urlencode(query)))
        if not batch:
            return
        validate_batch(batch, username)
        timestamps = [ts for ts in map(created, batch) if ts is not None]
        if not timestamps:
            raise ValueError(f"{source['name']} returned posts without timestamps")

        ids = {str(post.get("id") or "") for post in batch} - {""}
        fresh = ids - seen
        seen |= ids
        repeated = 0 if fresh else repeated + 1
        if repeated > 1:
            raise ValueError(f"{source['name']} pagination stopped advancing")
        oldest = min(timestamps)
        # Overlap by one second so posts sharing the boundary timestamp are not
        # skipped, but always move strictly backwards so paging terminates.
        cursor = oldest + 1 if fresh else oldest
        if before is not None:
            cursor = min(cursor, before - 1)
        if on_page(batch, cursor, max(timestamps)):
            return
        if stop_at is not None and oldest <= stop_at:
            return
        before = cursor
        time.sleep(source["page_delay"])


def has_media(post: dict) -> bool:
    return bool(extract_media([post])[0])


def newest_media_posts(posts: list[dict], count: int) -> list[dict]:
    return [post for post in sort_posts(posts) if has_media(post)][:count]


def fetch_all_posts(username: str, destination: Path, max_posts: int | None = None,
                    refresh: bool = False, diagnose: bool = False,
                    failed_post_ids: set[str] | None = None) -> tuple[list[dict], str | None]:
    """Reconcile all sources. Keep cached posts and independent archive checkpoints.

    A limited run and diagnostics never advance persistent crawl checkpoints.
    """
    saved_posts = load_saved_posts(destination)
    posts_by_id = {str(post["id"]): post for post in saved_posts if post.get("id")}
    checkpoint_path = destination.with_name("metadata_checkpoint.json")
    checkpoint = {} if refresh else load_checkpoint(checkpoint_path, saved_posts)
    source_ids = {}
    errors = []

    def persist_checkpoint():
        if not diagnose and not max_posts:
            write_json(checkpoint_path, checkpoint)

    # Refresh invalidates stale cursors, not the post cache or media manifest.
    if refresh:
        persist_checkpoint()

    def save_batch(key, batch):
        for post in batch:
            post_id = str(post["id"])
            source_ids[key].add(post_id)
            posts_by_id[post_id] = merge_post(posts_by_id.get(post_id), post, key)
        if not diagnose:
            write_json(destination, sort_posts(posts_by_id.values()))

    def sync_archive(key):
        source = SOURCES[key]
        progress = checkpoint.setdefault(key, {})
        if key == "pullpush" and not progress.get("pagination_v2"):
            # Older cursors did not retain boundary exclusions. Rebuild once
            # without touching cached posts or download/deduplication history.
            progress.clear()
            progress["pagination_v2"] = True
            persist_checkpoint()
        if progress.get("newest") is not None:
            newest = progress["newest"]

            def on_new_page(batch, cursor, page_newest, boundary_ids=None):
                nonlocal newest
                save_batch(key, batch)
                newest = max(newest, page_newest)

            crawl_source(source, username, None, progress["newest"] - INCREMENTAL_OVERLAP, on_new_page)
            progress["newest"] = newest
            persist_checkpoint()

        if not progress.get("complete"):
            if progress.get("before") is not None:
                print(f"Resuming incomplete {source['name']} fetch from {progress['before']}")

            def on_history_page(batch, cursor, page_newest, boundary_ids=None):
                save_batch(key, batch)
                progress["before"] = cursor
                if boundary_ids is not None:
                    progress["boundary_ids"] = boundary_ids
                progress["newest"] = max(progress.get("newest") or page_newest, page_newest)
                persist_checkpoint()

            crawl_source(source, username, progress.get("before"), None, on_history_page, progress.get("boundary_ids"))
            progress["complete"] = True
            persist_checkpoint()

    for key, source in SOURCES.items():
        source_ids[key] = set()
        with_media = set()
        before_count = len(posts_by_id)

        def on_page(batch, cursor, page_newest, boundary_ids=None):
            save_batch(key, batch)
            with_media.update(str(post["id"]) for post in batch if has_media(posts_by_id[str(post["id"])]))
            return bool(max_posts and len(with_media) >= max_posts)

        try:
            if key == "live_reddit":
                status = crawl_live(username, on_page)
                # Old failures may fall outside the bounded profile listing.
                missing = [] if max_posts else sorted(set(failed_post_ids or ()) - source_ids[key])
                missing = [post_id for post_id in missing if re.fullmatch(r"[a-z0-9]+", post_id)]
                for offset in range(0, len(missing), 50):
                    query = urllib.parse.urlencode({
                        "id": ",".join("t3_" + post_id for post_id in missing[offset:offset + 50]),
                        "raw_json": "1",
                    })
                    batch = normalize_post_response(request_json("https://www.reddit.com/api/info.json?" + query))
                    validate_batch(batch, username)
                    save_batch(key, batch)
                    if offset + 50 < len(missing):
                        time.sleep(source["page_delay"])
            elif max_posts:
                crawl_source(source, username, None, None, on_page)
                status = "limited scan"
            else:
                sync_archive(key)
                status = "archive scan completed"
            print(f"{source['name']}: {len(source_ids[key])} posts seen, "
                  f"{len(posts_by_id) - before_count} new to cache ({status})")
        except Exception as error:
            errors.append(f"{source['name']}: {error}")
            print(f"{source['name']}: incomplete/unavailable ({error}); "
                  f"{len(source_ids[key])} posts seen before failure", file=sys.stderr)

    union = set().union(*source_ids.values())
    for key, ids in source_ids.items():
        others = set().union(*(other for name, other in source_ids.items() if name != key))
        print(f"{SOURCES[key]['name']}: {len(ids - others)} unique among this run's responses")
    print(f"Reconciled {len(union)} distinct posts this run; {len(posts_by_id)} total including cache.")
    if not union:
        print("No posts returned this run; this does not establish that the account has no posts.")
    print("Source coverage is best effort; no source guarantees complete public history.")
    return sort_posts(posts_by_id.values()), "; ".join(errors) or None


def safe_name(value: str, limit: int = 70) -> str:
    value = re.sub(r"[^A-Za-z0-9._ -]+", "_", value).strip(" ._")
    return (value or "untitled")[:limit].rstrip()


def extension_for(metadata: dict, url: str) -> str:
    mime = str(metadata.get("m") or "").lower()
    if mime in MIME_EXTENSIONS:
        return MIME_EXTENSIONS[mime]
    extension = Path(urllib.parse.urlparse(url).path).suffix.lower()
    return extension if extension in MEDIA_EXTENSIONS else ".bin"


def preview_source(post: dict) -> str | None:
    try:
        return html.unescape(post["preview"]["images"][0]["source"]["url"])
    except (KeyError, IndexError, TypeError):
        return None


# Restored v1.3.0 gallery engine
def extract_media(posts: list[dict]) -> tuple[list[dict], list[dict]]:
    items: list[dict] = []
    warnings: list[dict] = []
    seen_urls: set[str] = set()

    for outer in posts:
        outer_id = str(outer.get("id") or "unknown")
        outer_title = str(outer.get("title") or "untitled")
        outer_created = float(outer.get("created_utc") or 0)
        item_count = len(items)
        candidates = [outer] + [p for p in (outer.get("crosspost_parent_list") or []) if isinstance(p, dict)]

        for post in candidates:
            metadata = post.get("media_metadata") or {}
            gallery = (post.get("gallery_data") or {}).get("items", [])
            order = [entry.get("media_id") for entry in gallery if not entry.get("is_deleted")]
            order = [media_id for media_id in order if media_id] or list(metadata)

            for position, media_id in enumerate(order, 1):
                info = metadata.get(media_id)
                if not isinstance(info, dict) or not info:
                    continue
                source = html.unescape(str((info.get("s") or {}).get("u") or (info.get("s") or {}).get("gif") or (info.get("s") or {}).get("mp4") or ""))
                extension = extension_for(info, source)
                if extension == ".bin":
                    continue
                original = f"https://i.redd.it/{media_id}{extension}"
                if original in seen_urls:
                    continue
                seen_urls.add(original)
                fallback_urls = [source] if source and source != original else []
                if extension in {".jpg", ".jpeg"}:
                    alt = f"https://i.redd.it/{media_id}" + (".jpeg" if extension == ".jpg" else ".jpg")
                    if alt not in fallback_urls:
                        fallback_urls.append(alt)
                items.append({
                    "post_id": outer_id,
                    "title": outer_title,
                    "created_utc": outer_created,
                    "position": position,
                    "media_id": str(media_id),
                    "url": original,
                    "fallback_urls": fallback_urls,
                    "extension": extension,
                    "type": "video" if extension in VIDEO_EXTENSIONS else "image",
                })

            direct = html.unescape(str(post.get("url_overridden_by_dest") or post.get("url") or ""))
            if (post.get("post_hint") == "image" and not metadata
                    and Path(urllib.parse.urlparse(direct).path).suffix.lower() not in IMAGE_EXTENSIONS):
                direct = preview_source(post) or direct
            parsed = urllib.parse.urlparse(direct)
            host = parsed.netloc.lower().removeprefix("www.")
            direct_extension = Path(parsed.path).suffix.lower()

            if host and parsed.scheme in {"http", "https"} and direct_extension in IMAGE_EXTENSIONS:
                if direct not in seen_urls:
                    seen_urls.add(direct)
                    fallback = preview_source(post) if host in {"i.redd.it", "preview.redd.it"} else None
                    fallback_urls = [fallback] if fallback and fallback != direct else []
                    if host == "i.redd.it" and direct_extension in {".jpeg", ".jpg"}:
                        alt = parsed._replace(path=str(Path(parsed.path).with_suffix(
                            ".jpg" if direct_extension == ".jpeg" else ".jpeg"))).geturl()
                        if alt not in fallback_urls:
                            fallback_urls.append(alt)
                    items.append({
                        "post_id": outer_id,
                        "title": outer_title,
                        "created_utc": outer_created,
                        "position": 1,
                        "media_id": (Path(parsed.path).stem if host in {"i.redd.it", "preview.redd.it"}
                                     else hashlib.sha256(direct.encode()).hexdigest()[:24]),
                        "url": direct,
                        "fallback_urls": fallback_urls,
                        "extension": direct_extension,
                        "type": "image",
                    })

            if (host and parsed.scheme in {"http", "https"} and
                    direct_extension in VIDEO_EXTENSIONS and direct not in seen_urls
                    and host != "v.redd.it" and not (host == "redgifs.com" or host.endswith(".redgifs.com"))):
                seen_urls.add(direct)
                items.append({
                    "post_id": outer_id, "title": outer_title, "created_utc": outer_created,
                    "position": 1, "media_id": hashlib.sha256(direct.encode()).hexdigest()[:24],
                    "url": direct, "fallback_urls": [], "extension": direct_extension, "type": "video",
                })

            reddit_video = ((post.get("secure_media") or {}).get("reddit_video")
                            or (post.get("media") or {}).get("reddit_video") or {})
            fallback_video = html.unescape(str(reddit_video.get("fallback_url") or ""))
            if fallback_video and fallback_video not in seen_urls:
                seen_urls.add(fallback_video)
                permalink = "https://www.reddit.com" + str(post.get("permalink") or "")
                items.append({
                    "post_id": outer_id,
                    "title": outer_title,
                    "created_utc": outer_created,
                    "position": 1,
                    "media_id": outer_id,
                    "url": fallback_video,
                    "fallback_urls": [],
                    "extension": ".mp4",
                    "type": "video",
                    "page_url": permalink,
                    "hls_url": html.unescape(str(reddit_video.get("hls_url") or "")),
                    "has_audio": reddit_video.get("has_audio"),
                })

            if (host == "redgifs.com" or host.endswith(".redgifs.com")) and direct not in seen_urls:
                seen_urls.add(direct)
                items.append({
                    "post_id": outer_id,
                    "title": outer_title,
                    "created_utc": outer_created,
                    "position": 1,
                    "media_id": Path(parsed.path).name or outer_id,
                    "url": direct,
                    "fallback_urls": [],
                    "extension": ".mp4",
                    "type": "video",
                    "page_url": direct,
                })

            if post.get("is_gallery") and not metadata:
                warning = {"post_id": str(post.get("id") or outer_id), "reason": "gallery metadata missing"}
                if warning not in warnings:
                    warnings.append(warning)

        if len(items) == item_count and (outer.get("is_video") or outer.get("is_gallery")
                                        or outer.get("post_hint") in {"image", "hosted:video", "rich:video"}):
            warning = {"post_id": outer_id, "reason": "no new supported media URLs (missing, unsupported, or repeated)"}
            if warning not in warnings:
                warnings.append(warning)

    return items, warnings


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class NotMediaError(Exception):
    """The server answered with something other than a media file, such as an HTML error page."""


def download_url(url: str, destination: Path) -> None:
    temporary = destination.with_suffix(destination.suffix + ".part")
    try:
        with request(url) as response, temporary.open("wb") as output:
            content_type = (response.headers.get("Content-Type") or "").lower()
            head = response.read(512)
            # Image and video formats never start with "<" or "{"; pages and JSON errors do
            if (content_type.startswith("text/") or "html" in content_type or "json" in content_type
                    or not head or head.lstrip()[:1] in (b"<", b"{")):
                raise NotMediaError(f"got {content_type or 'an empty response'} instead of media")
            output.write(head)
            shutil.copyfileobj(response, output)
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)


def download_reddit_video(item: dict, destination: Path) -> str:
    """Fetch a Reddit-hosted video straight from v.redd.it, avoiding reddit.com
    post pages, which now block logged-out downloaders. Returns the URL used."""
    errors = []
    ffmpeg = shutil.which("ffmpeg")
    if item.get("hls_url") and ffmpeg:
        # The HLS playlist carries both picture and sound; ffmpeg joins them into one mp4
        temporary = destination.with_name(destination.stem + ".part" + destination.suffix)
        try:
            subprocess.run(
                [ffmpeg, "-v", "error", "-y", "-user_agent", USER_AGENT,
                 "-i", item["hls_url"], "-c", "copy", str(temporary)],
                check=True, capture_output=True, timeout=1800,
            )
            if temporary.stat().st_size > 0:
                temporary.replace(destination)
                return item["hls_url"]
            errors.append("ffmpeg produced an empty file")
        except subprocess.CalledProcessError as error:
            errors.append(f"ffmpeg: {error.stderr.decode(errors='replace').strip()[-300:]}")
        except Exception as error:
            errors.append(f"ffmpeg: {error}")
        finally:
            temporary.unlink(missing_ok=True)
    if item.get("has_audio") is False:
        # No sound track, so the plain video file is the whole thing
        download_url(item["url"], destination)
        return item["url"]
    raise RuntimeError("; ".join(errors) or "no direct video source available")


def choose_filename(item: dict) -> str:
    token = safe_name(str(item.get("media_id") or "media"), 30)
    title = safe_name(item["title"], 50)
    return f"{item['post_id']}_{item['position']:02d}_{token}_{title}{item['extension']}"


def video_files(media_folder: Path, stem: str) -> list[Path]:
    """Finished video files for a stem, whatever extension yt-dlp chose.

    Requires the name to be exactly stem + extension, so per-format
    intermediates left by an unfinished merge (stem.f137.mp4) don't count.
    """
    return [
        path for path in media_folder.glob(stem + ".*")
        if path.stem == stem and path.suffix.lower() in VIDEO_EXTENSIONS
        and path.is_file() and path.stat().st_size > 0
    ]


def manifest_file(media_folder: Path, record: dict) -> Path | None:
    """Only accept a recorded basename in the configured output folder."""
    name = record.get("file")
    if not isinstance(name, str) or not name or Path(name).name != name or name in {".", ".."}:
        return None
    path = media_folder / name
    if path.is_symlink():
        return None
    return path


def local_media_present(path: Path | None) -> bool:
    return bool(path is not None and path.is_file() and path.stat().st_size > 0)


def local_summary(media_folder: Path, state: dict) -> dict:
    """Counts physical files separately from historical successful manifest entries."""
    verified = missing = 0
    for record in state.values():
        if record.get("status") not in ARCHIVED_STATUSES and not record.get("previous_archive"):
            continue
        if record.get("status") in DUPLICATE_STATUSES:
            continue
        if local_media_present(manifest_file(media_folder, record)):
            verified += 1
        else:
            missing += 1
    files = sum(1 for path in media_folder.iterdir()
                if path.suffix.lower() in MEDIA_EXTENSIONS and not path.is_symlink()
                and local_media_present(path)) if media_folder.is_dir() else 0
    return {"verified": verified, "missing": missing, "files": files}


def print_local_summary(media_folder: Path, state: dict) -> dict:
    counts = local_summary(media_folder, state)
    print(f"Verified archived records: {counts['verified']}")
    print(f"Missing/empty archived records: {counts['missing']}")
    print(f"Actual media files: {counts['files']}")
    if counts["missing"]:
        print("Historical archive records do not match local storage. Use --restore-missing to retry missing items.")
    return counts


def download_items(items: list[dict], media_folder: Path, state: dict, state_path: Path,
                   count_failures: bool = True, retry_failed: bool = False,
                   restore_missing: bool = False) -> tuple[int, int]:
    """Download each item once. `count_failures` is False when this run couldn't
    confirm it was online, so failures don't count towards giving up on an item."""
    yt_dlp = shutil.which("yt-dlp")
    new_downloads = 0
    failures = 0

    for number, item in enumerate(items, 1):
        media_id = str(item.get("media_id") or "")
        key = media_id if media_id else item["url"]

        previous = state.get(key) or state.get(item["url"]) or {}
        status = previous.get("status")

        restoring = False
        if status in ARCHIVED_STATUSES:
            recorded = manifest_file(media_folder, previous)
            if local_media_present(recorded):
                print(f"[{number}/{len(items)}] Manifest: verified on disk ({media_id or item['url']}) -> skipped")
                continue
            if not restore_missing:
                print(f"[{number}/{len(items)}] Manifest: archived file missing/empty ({media_id or item['url']}); use --restore-missing")
                continue
            restoring = True
            print(f"[{number}/{len(items)}] Restoring missing archived file ({media_id or item['url']})")

        if previous.get("previous_archive") and status in FAILED_STATUSES and not restore_missing and not retry_failed:
            print(f"[{number}/{len(items)}] Manifest: prior restoration failed; use --restore-missing")
            continue

        if status in DUPLICATE_STATUSES:
            print(f"[{number}/{len(items)}] Manifest: known duplicate ({media_id or item['url']}) -> skipped")
            continue

        changed_urls = any(previous.get(field) != item.get(field) for field in
                           ("url", "fallback_urls", "hls_url", "page_url"))
        exhausted = (status in DEAD_STATUSES or
                     (status == "failed_404" and int(previous.get("attempts") or 0) >= MAX_DOWNLOAD_ATTEMPTS))
        if exhausted and not retry_failed and not changed_urls:
            if status == "failed_404":
                previous["status"] = "permanently_unavailable"
                write_json(state_path, state)
            print(f"[{number}/{len(items)}] Manifest: retry limit reached ({media_id or item['url']}); use --retry-failed")
            continue
        attempts = 0 if retry_failed or changed_urls else int(previous.get("attempts") or 0)

        destination = (manifest_file(media_folder, previous) if restoring or previous.get("previous_archive") else None) or (media_folder / choose_filename(item))
        record = {**item, "file": destination.name, "status": "pending"}
        if restoring:
            record["previous_archive"] = {field: previous.get(field) for field in
                                          ("file", "status", "sha256", "bytes", "downloaded_from")}
        elif previous.get("previous_archive"):
            record["previous_archive"] = previous["previous_archive"]
        # Migrate legacy URL-keyed state when updating it; prevent stale duplicate records.
        if key != item["url"] and key not in state and item["url"] in state:
            state.pop(item["url"])
        # Whether a failure here says something about the item rather than our connection
        conclusive = False

        try:
            on_disk = video_files(media_folder, destination.stem) if item["type"] == "video" else []
            if on_disk:
                destination = max(on_disk, key=lambda path: path.stat().st_size)
                record["file"] = destination.name
            if destination.is_file() and destination.stat().st_size > 0:
                record["status"] = "existing"
                print(f"[{number}/{len(items)}] existing on disk: {destination.name}")
            elif item["type"] == "video" and item.get("page_url"):
                errors = []
                if item.get("hls_url") or item.get("has_audio") is False:
                    try:
                        record["downloaded_from"] = download_reddit_video(item, destination)
                    except Exception as error:
                        errors.append(f"direct: {error}")
                if "downloaded_from" not in record:
                    # Last resort: let yt-dlp work it out from the post page
                    if not yt_dlp:
                        conclusive = conclusive and bool(errors)
                        raise RuntimeError(" | ".join(errors + ["yt-dlp is required for video downloads"]))
                    stem = destination.with_suffix("")
                    template = str(stem) + ".%(ext)s"
                    try:
                        subprocess.run(
                            [yt_dlp, "--no-playlist", "--no-overwrites", "-o", template, item["page_url"]],
                            check=True,
                        )
                    except subprocess.CalledProcessError as error:
                        raise RuntimeError(" | ".join(errors + [f"yt-dlp exited with status {error.returncode}"]))
                    matches = video_files(media_folder, stem.name)
                    if not matches:
                        raise RuntimeError("yt-dlp completed without producing a file")
                    destination = max(matches, key=lambda path: path.stat().st_size)
                    record["file"] = destination.name
                    record["downloaded_from"] = item["page_url"]
                record["status"] = "downloaded"
                new_downloads += 1
                print(f"[{number}/{len(items)}] downloaded: {record['file']}")
            else:
                errors = []
                http_codes = []
                for candidate in [item["url"]] + list(item.get("fallback_urls") or []):
                    try:
                        download_url(candidate, destination)
                        record["downloaded_from"] = candidate
                        record["status"] = "downloaded"
                        new_downloads += 1
                        break
                    except urllib.error.HTTPError as error:
                        http_codes.append(error.code)
                        errors.append(f"{candidate}: {error}")
                    except NotMediaError as error:
                        http_codes.append("not_media")
                        errors.append(f"{candidate}: {error}")
                    except Exception as error:
                        http_codes.append(None)
                        errors.append(f"{candidate}: {error}")
                if record["status"] != "downloaded":
                    # Only call it dead when every source said the file is gone
                    if http_codes and all(code in GONE_HTTP_CODES for code in http_codes):
                        record["status"] = "failed_404"
                    else:
                        record["status"] = "failed"
                    conclusive = bool(http_codes) and all(code in GONE_HTTP_CODES for code in http_codes)
                    raise RuntimeError(" | ".join(errors))
                print(f"[{number}/{len(items)}] downloaded: {record['file']}")

            if destination.is_file():
                record["bytes"] = destination.stat().st_size
                record["sha256"] = file_sha256(destination)
        except Exception as error:
            if record["status"] == "pending":
                record["status"] = "failed"
            if record["status"] in FAILED_STATUSES:
                record["attempts"] = attempts + int(conclusive and count_failures)
                if conclusive and record["attempts"] >= MAX_DOWNLOAD_ATTEMPTS:
                    record["status"] = "permanently_unavailable"
            record["error"] = str(error)
            failures += 1
            print(f"[{number}/{len(items)}] {record['status']}: {record['file']} ({error})", file=sys.stderr)

        state[key] = record
        write_json(state_path, state)

    return new_downloads, failures


def image_fingerprint(path: Path) -> dict | None:
    """Return width, height and a 64-bit difference hash of the first frame."""
    try:
        probe = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=width,height", "-of", "json", str(path)],
            check=True, capture_output=True, timeout=60,
        )
        stream = json.loads(probe.stdout)["streams"][0]
        width, height = int(stream["width"]), int(stream["height"])
        frame = subprocess.run(
            ["ffmpeg", "-v", "error", "-i", str(path), "-frames:v", "1",
             "-vf", "scale=9:8:flags=area,format=gray", "-f", "rawvideo", "-"],
            check=True, capture_output=True, timeout=60,
        ).stdout
    except Exception as error:
        print(f"Could not fingerprint {path.name}: {error}", file=sys.stderr)
        return None
    if len(frame) != 72 or not width or not height:
        return None
    bits = 0
    for row in range(8):
        for column in range(8):
            bits = (bits << 1) | (frame[row * 9 + column] > frame[row * 9 + column + 1])
    return {"width": width, "height": height, "dhash": f"{bits:016x}"}


def similar_hash_pairs(hashes: list[int]) -> Iterator[tuple[int, int]]:
    """Index pairs whose hashes might be within VISUAL_HASH_DISTANCE bits.

    Splits each 64-bit hash into VISUAL_HASH_DISTANCE + 1 bands. Two hashes that
    differ in at most that many bits must agree exactly on at least one band, so
    only images sharing a band need comparing instead of every possible pair.
    Pairs are yielded lazily in (i, j) order, so memory stays linear even when
    many images share a band.
    """
    bands = VISUAL_HASH_DISTANCE + 1
    edges = [round(64 * band / bands) for band in range(bands + 1)]
    keys = [
        [(band, (value >> edges[band]) & ((1 << (edges[band + 1] - edges[band])) - 1)) for band in range(bands)]
        for value in hashes
    ]
    buckets: dict[tuple[int, int], list[int]] = defaultdict(list)
    for index, index_keys in enumerate(keys):
        for key in index_keys:
            buckets[key].append(index)
    for first, index_keys in enumerate(keys):
        later: set[int] = set()
        for key in index_keys:
            later.update(buckets[key])
        for second in sorted(other for other in later if other > first):
            yield first, second


def remove_duplicate(state: dict, key: str, keeper_key: str, media_folder: Path, status: str) -> None:
    record = state[key]
    target = manifest_file(media_folder, record)
    keeper = manifest_file(media_folder, state[keeper_key])
    if target is None or keeper is None or target == keeper or not local_media_present(keeper):
        raise ValueError("Refusing to delete duplicate without a distinct verified keeper")
    target.unlink(missing_ok=True)
    record["status"] = status
    record["duplicate_of"] = state[keeper_key]["file"]
    print(f"Removed {status.removeprefix('deleted_').replace('_', ' ')}: {record['file']} (kept {record['duplicate_of']})")


def deduplicate(media_folder: Path, state: dict, state_path: Path) -> int:
    """Delete exact (same SHA-256) and visual (near-identical image) duplicates."""
    live = {
        key: record for key, record in state.items()
        if record.get("status") in ARCHIVED_STATUSES
        and local_media_present(manifest_file(media_folder, record))
    }
    # Two manifest keys may name the same physical file. Never unlink it as
    # its own duplicate; keep one canonical record and mark the others aliases.
    by_file = {}
    for key, record in list(live.items()):
        filename = record["file"]
        if filename in by_file:
            record["status"] = "deleted_exact_duplicate"
            record["duplicate_of"] = filename
            record["duplicate_alias"] = True
            del live[key]
            print(f"Manifest alias merged without deleting file: {filename}")
        else:
            by_file[filename] = key
    for record in live.values():
        if not record.get("sha256"):
            record["sha256"] = file_sha256(media_folder / record["file"])

    def oldest_first(key: str):
        record = state[key]
        return (float(record.get("created_utc") or 0), record["file"])

    removed = 0
    by_hash: dict[str, list[str]] = defaultdict(list)
    for key, record in live.items():
        by_hash[record["sha256"]].append(key)
    for keys in by_hash.values():
        if len(keys) < 2:
            continue
        keeper, *others = sorted(keys, key=oldest_first)
        for key in others:
            remove_duplicate(state, key, keeper, media_folder, "deleted_exact_duplicate")
            del live[key]
            removed += 1

    images = []
    for key, record in live.items():
        if Path(record["file"]).suffix.lower() not in IMAGE_EXTENSIONS:
            continue
        if not record.get("dhash"):
            fingerprint = image_fingerprint(media_folder / record["file"])
            if not fingerprint:
                continue
            record.update(fingerprint)
        # A flat image hashes to all zeros and would match every other flat image
        if int(record["dhash"], 16) == 0:
            continue
        images.append(key)

    def quality(key: str):
        record = state[key]
        return (record["width"] * record["height"], record.get("bytes") or 0, -oldest_first(key)[0])

    deleted: set[str] = set()
    for i, j in similar_hash_pairs([int(state[key]["dhash"], 16) for key in images]):
        first, second = images[i], images[j]
        if first in deleted or second in deleted:
            continue
        a, b = state[first], state[second]
        ratio_a, ratio_b = a["width"] / a["height"], b["width"] / b["height"]
        if abs(ratio_a - ratio_b) > ASPECT_TOLERANCE * max(ratio_a, ratio_b):
            continue
        if bin(int(a["dhash"], 16) ^ int(b["dhash"], 16)).count("1") > VISUAL_HASH_DISTANCE:
            continue
        keeper, loser = (first, second) if quality(first) >= quality(second) else (second, first)
        remove_duplicate(state, loser, keeper, media_folder, "deleted_visual_duplicate")
        deleted.add(loser)
        removed += 1

    write_json(state_path, state)
    return removed


def refresh_gallery(media_folder: Path) -> None:
    if (media_folder / ".nomedia").exists():
        print("Skipping Android gallery scan: .nomedia present in media folder.")
        return
    scanner = shutil.which("termux-media-scan")
    if not scanner:
        return
    try:
        subprocess.run([scanner, "-r", str(media_folder)], check=True, capture_output=True, timeout=120)
        print("Android gallery scan completed.")
    except Exception as error:
        print(f"Gallery scan error: {error}", file=sys.stderr)


def install_path() -> Path | None:
    prefix = os.environ.get("PREFIX")
    if not prefix:
        print("PREFIX is not set. Run inside Termux.", file=sys.stderr)
        return None
    return Path(prefix) / "bin" / "reddit-archive"


def version_tuple(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in re.findall(r"\d+", version))


def update_self() -> int:
    """Replace the installed command with the latest version from GitHub."""
    destination = install_path()
    if destination is None:
        return 2
    try:
        with request(UPDATE_URL, retries=3, timeout=30) as response:
            source = response.read().decode("utf-8")
    except Exception as error:
        print(f"Could not download the update: {error}", file=sys.stderr)
        return 1

    # Refuse anything that isn't a working copy of this script, so a bad download can't break the install
    match = re.search(r'^VERSION = "([^"]+)"', source, flags=re.MULTILINE)
    try:
        compile(source, UPDATE_URL, "exec")
    except SyntaxError as error:
        match = None
        print(f"Downloaded file is not valid Python ({error}).", file=sys.stderr)
    if not match or "def main(" not in source:
        print("Downloaded file is not reddit-archive; installed version left unchanged.", file=sys.stderr)
        return 1

    latest = match.group(1)
    if destination.is_file():
        installed = re.search(r'^VERSION = "([^"]+)"', destination.read_text(encoding="utf-8", errors="replace"), flags=re.MULTILINE)
        current = installed.group(1) if installed else "unknown"
        if installed and version_tuple(latest) == version_tuple(current):
            print(f"Already up to date ({current}).")
            return 0
        if installed and version_tuple(latest) < version_tuple(current):
            print(f"GitHub has {latest}, older than the installed {current}; not downgrading.")
            return 0
    else:
        current = "not installed"
        if version_tuple(latest) < version_tuple(VERSION):
            print(f"GitHub has {latest}, older than this copy ({VERSION}); run --install to install this copy instead.")
            return 0

    temporary = destination.with_name(".reddit-archive.new")
    try:
        temporary.write_text(source, encoding="utf-8")
        temporary.chmod(0o755)
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
    print(f"Installed reddit-archive {latest}" if current == "not installed" else f"Updated reddit-archive {current} -> {latest}")
    return 0


def install_self() -> int:
    destination = install_path()
    if destination is None:
        return 2
    source = Path(__file__).resolve()
    shutil.copy2(source, destination)
    destination.chmod(0o755)
    print(f"Installed: {destination}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("username", nargs="?", help="Reddit username without u/")
    parser.add_argument("--install", action="store_true", help="Install as the reddit-archive command")
    parser.add_argument("--update", action="store_true", help="Install the latest version from GitHub")
    parser.add_argument("--version", action="version", version=f"%(prog)s {VERSION}")
    parser.add_argument(
        "--manifest-dir",
        type=Path,
        default=DEFAULT_MANIFEST_ROOT,
        help="Parent folder for manifests (default: /storage/emulated/0/Download/reddit_manifests)",
    )
    parser.add_argument(
        "--media-root",
        type=Path,
        default=DEFAULT_MEDIA_ROOT,
        help="Parent directory for media folder (default: /storage/emulated/0)",
    )
    parser.add_argument("--no-dedup", action="store_true", help="Keep duplicate files instead of deleting them")
    parser.add_argument(
        "--max-posts",
        type=int,
        metavar="N",
        help="Only archive the N newest posts that have media (default: all)",
    )
    parser.add_argument("--refresh", action="store_true", help="Re-scan archive history without deleting cache or media")
    parser.add_argument("--retry-failed", action="store_true", help="Reset retry limits for failed media")
    parser.add_argument("--diagnose", action="store_true", help="Check sources and media coverage without modifying files")
    parser.add_argument("--check-local", action="store_true", help="Check manifest against local files only; no network or changes")
    parser.add_argument("--restore-missing", action="store_true", help="Retry archived files missing from the output folder")
    argv = sys.argv[1:]
    # A single-hyphen username is not a supported option. For a username
    # starting with two hyphens use u/NAME or the explicit -- separator.
    for index, token in enumerate(argv):
        if token == "--":
            break
        if re.fullmatch(r"-[A-Za-z0-9_][A-Za-z0-9_-]{1,18}", token):
            if index == 0 or argv[index - 1] not in {"--manifest-dir", "--media-root", "--max-posts"}:
                argv[index] = "u/" + token
                break
    args = parser.parse_args(argv)

    if args.install:
        return install_self()
    if args.update:
        return update_self()
    if not args.username:
        parser.error("username is required")
    if args.max_posts is not None and args.max_posts < 1:
        parser.error("--max-posts must be 1 or more")
    if not args.diagnose and not args.check_local and not args.no_dedup and (not shutil.which("ffmpeg") or not shutil.which("ffprobe")):
        parser.error("ffmpeg and ffprobe are required for deduplication (or pass --no-dedup)")

    username = re.sub(r"^u/", "", args.username.strip(), flags=re.IGNORECASE)
    if not re.fullmatch(r"[A-Za-z0-9_-]{3,20}", username):
        parser.error("invalid Reddit username")

    user_manifest_dir = args.manifest_dir.expanduser() / username
    media_folder = args.media_root.expanduser() / username
    if not args.diagnose and not args.check_local:
        user_manifest_dir.mkdir(parents=True, exist_ok=True)
        media_folder.mkdir(parents=True, exist_ok=True)

    posts_path = user_manifest_dir / "posts.json"
    state_path = user_manifest_dir / "state.json"

    state = inspect_manifest_history(user_manifest_dir)

    print(f"Media Output:     {media_folder}")
    print(f"Manifest Records: {user_manifest_dir}\n")
    print_local_summary(media_folder, state)
    if args.check_local:
        print("Local check only: no network, manifests or media changed.")
        return 0


    if args.max_posts:
        print(f"Fetching the {args.max_posts} newest posts with media...")
    else:
        print("Checking all public metadata sources...")
    posts, metadata_error = fetch_all_posts(
        username, posts_path, args.max_posts, args.refresh, args.diagnose,
        {str(record["post_id"]) for record in state.values()
         if record.get("post_id") and record.get("status") in FAILED_STATUSES},
    )
    if metadata_error:
        print(f"Metadata coverage incomplete ({metadata_error}); continuing with available posts.", file=sys.stderr)

    if args.max_posts:
        posts = newest_media_posts(posts, args.max_posts)
    items, warnings = extract_media(posts)
    if args.max_posts:
        print(f"Limited to the {len(posts)} newest posts with media ({len(items)} media candidates)")
    else:
        print(f"Found {len(posts)} total posts and {len(items)} media candidates")
    for warning in warnings:
        print(f"Post {warning['post_id']}: {warning['reason']}", file=sys.stderr)
    if args.diagnose:
        print("Diagnostic only: no manifests or media changed.")
        return 4 if metadata_error else 0
    if not shutil.which("yt-dlp") and any(item["type"] == "video" for item in items):
        print("yt-dlp not found: videos will be skipped and retried next run (pip install yt-dlp)", file=sys.stderr)

    new_downloads, failures = download_items(items, media_folder, state, state_path, retry_failed=args.retry_failed, restore_missing=args.restore_missing)
    write_json(state_path, state)

    if new_downloads > 0:
        print(f"\n{new_downloads} new file(s) downloaded.")
    elif not failures:
        print("\nNo new media downloaded; inspect source coverage and manifest skips above.")
    if failures:
        print(f"\n{failures} item(s) failed this run; see the errors above. Unavailable URLs are retried up to {MAX_DOWNLOAD_ATTEMPTS} confirmed failures; use --retry-failed to reset. Transient failures remain retryable.")

    duplicates_removed = 0
    if not args.no_dedup:
        print("\nChecking for duplicates...")
        duplicates_removed = deduplicate(media_folder, state, state_path)

    refresh_gallery(media_folder)

    print("\nRun Complete")
    print_local_summary(media_folder, state)
    print(f"New Downloads:      {new_downloads}")
    print(f"Failed:             {failures}")
    print(f"Duplicates Removed: {duplicates_removed}")
    return 4 if metadata_error else 0


if __name__ == "__main__":
    raise SystemExit(main())
