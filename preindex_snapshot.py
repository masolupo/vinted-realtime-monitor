"""Fetch and preserve everything useful from a Vinted item page.

The raw HTML is the source of truth. JSON-LD and the decoded React Server Components
(Next.js `self.__next_f.push`) chunks are also stored as JSON, so the extraction can be
improved later without refetching unavailable items.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from datetime import datetime, timezone
from html.parser import HTMLParser

EXTRACTOR_VERSION = "2026-12-27.1"
CHALLENGE_RE = re.compile(
    r"(verify you are human|enable javascript and cookies|checking your browser|"
    r"just a moment\.\.\.|access denied|unusual traffic)",
    re.I,
)
NEXT_F_RE = re.compile(r"self\.__next_f\.push\((.*)\)\s*;?\s*$", re.S)


class _PageCollector(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.scripts = []
        self.meta = []
        self.title_parts = []
        self._script = None
        self._title = None
        self._captures = []
        self.testids = defaultdict(list)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        self.stack.append(tag)
        depth = len(self.stack)
        if tag == "script":
            self._script = {"attrs": attrs, "parts": []}
        elif tag == "title":
            self._title = []
        elif tag == "meta":
            self.meta.append(attrs)
        if "data-testid" in attrs:
            self._captures.append({
                "testid": attrs["data-testid"], "depth": depth, "parts": [],
            })

    def handle_data(self, data):
        if self._script is not None:
            self._script["parts"].append(data)
        if self._title is not None:
            self._title.append(data)
        for capture in self._captures:
            capture["parts"].append(data)

    def handle_endtag(self, tag):
        if tag == "script" and self._script is not None:
            self.scripts.append({
                "attrs": self._script["attrs"], "text": "".join(self._script["parts"]),
            })
            self._script = None
        if tag == "title" and self._title is not None:
            self.title_parts.append("".join(self._title))
            self._title = None
        while self._captures and self._captures[-1]["depth"] == len(self.stack):
            capture = self._captures.pop()
            text = re.sub(r"\s+", " ", "".join(capture["parts"])).strip()
            self.testids[capture["testid"]].append(text)
        if self.stack:
            self.stack.pop()


def _json_loads(text):
    try:
        return json.loads(text)
    except (ValueError, TypeError):
        return None


def parse_page(html: str, item_id: int | None = None) -> dict:
    """Return normalized fields plus the complete set of decoded JSON payloads."""
    collector = _PageCollector()
    collector.feed(html)
    collector.close()

    meta = {}
    for attrs in collector.meta:
        key = attrs.get("property") or attrs.get("name") or attrs.get("itemprop")
        if key and "content" in attrs and key not in meta:
            meta[key] = attrs["content"]

    payloads = []
    json_ld = []
    next_f = []
    for script in collector.scripts:
        stype = (script["attrs"].get("type") or "").lower()
        text = script["text"].strip()
        if stype == "application/ld+json":
            parsed = _json_loads(text)
            if parsed is not None:
                json_ld.append(parsed)
                payloads.append({"kind": "json_ld", "data": parsed})
        match = NEXT_F_RE.fullmatch(text)
        if match:
            parsed = _json_loads(match.group(1))
            if parsed is not None:
                next_f.append(parsed)
                payloads.append({"kind": "next_f", "data": parsed})

    product = None
    for value in json_ld:
        candidates = value if isinstance(value, list) else value.get("@graph", [value]) if isinstance(value, dict) else []
        for candidate in candidates:
            if isinstance(candidate, dict) and candidate.get("@type") == "Product":
                product = candidate
                break
        if product:
            break

    offers = product.get("offers", {}) if isinstance(product, dict) else {}
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    if not isinstance(offers, dict):
        offers = {}
    brand = product.get("brand", {}) if isinstance(product, dict) else {}
    if isinstance(brand, dict):
        brand = brand.get("name")

    title = (collector.title_parts[0].strip() if collector.title_parts else "") or meta.get("og:title") or ""
    image = (product or {}).get("image") if isinstance(product, dict) else None
    images = image if isinstance(image, list) else [image] if image else []
    if meta.get("og:image") and meta["og:image"] not in images:
        images.append(meta["og:image"])

    normalized = {
        "item_id": str(item_id) if item_id is not None else None,
        "title": (product or {}).get("name") or title,
        "description": (product or {}).get("description") or meta.get("og:description"),
        "brand": brand,
        "category": (product or {}).get("category"),
        "color": (product or {}).get("color"),
        "condition": offers.get("itemCondition"),
        "availability": offers.get("availability"),
        "price": {
            "amount": offers.get("price"),
            "currency": offers.get("priceCurrency"),
        },
        "canonical_url": offers.get("url") or meta.get("og:url"),
        "image_urls": images,
        "meta": meta,
        "attribute_texts": {key: values[:1] for key, values in collector.testids.items()},
    }
    return {
        "normalized": normalized,
        "payloads": payloads,
        "json_ld": json_ld,
        "next_f_count": len(next_f),
        "json_ld_count": len(json_ld),
    }


def _redirect_chain(response):
    result = []
    for item in getattr(response, "history", None) or []:
        result.append({
            "status": getattr(item, "status_code", None),
            "url": str(getattr(item, "url", "")),
            "location": (getattr(item, "headers", {}) or {}).get("location"),
        })
    return result


async def fetch_item_snapshot(session, item_id: int, domain: str) -> dict:
    """Fetch one item page and return a snapshot payload, or an error dict.

    The caller persists success with Store.save_snapshot; failures go back to the queue.
    """
    import time

    url = f"https://{domain}/items/{item_id}"
    started = time.monotonic()
    try:
        response = await session.get(
            url, allow_redirects=True, timeout=20,
            headers={"accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"},
        )
        elapsed_ms = int((time.monotonic() - started) * 1000)
        body = response.content or b""
        html = body.decode("utf-8", errors="replace")
        challenge = bool(CHALLENGE_RE.search(html[:100000]))
        if response.status_code != 200 or challenge or len(body) < 500:
            return {
                "ok": False,
                "http_status": response.status_code,
                "retryable": True,
                "error": "challenge page" if challenge else f"page HTTP {response.status_code}",
                "elapsed_ms": elapsed_ms,
            }
        parsed = parse_page(html, item_id)
        headers = response.headers
        safe_headers = {
            key: headers.get(key) for key in
            ("content-type", "date", "last-modified", "etag")
            if headers.get(key)
        }
        snapshot = {
            "item_id": item_id,
            "fetched_at": datetime.now(timezone.utc),
            "final_url": str(response.url),
            "http_status": response.status_code,
            "content_sha256": hashlib.sha256(body).hexdigest(),
            "content_bytes": len(body),
            "extractor_version": EXTRACTOR_VERSION,
            "raw_html": html,
            "payloads": parsed["payloads"],
            "normalized": parsed["normalized"],
            "response_meta": {
                "headers": safe_headers,
                "redirect_chain": _redirect_chain(response),
                "elapsed_ms": elapsed_ms,
                "json_ld_count": parsed["json_ld_count"],
                "next_f_count": parsed["next_f_count"],
            },
        }
        return {"ok": True, "snapshot": snapshot}
    except Exception as error:
        return {
            "ok": False, "retryable": True,
            "error": f"page fetch {error.__class__.__name__}",
            "elapsed_ms": int((time.monotonic() - started) * 1000),
        }
