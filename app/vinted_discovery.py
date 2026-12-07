"""Shared, query-free Vinted catalog discovery adapted from Vintrack's worker.

Copyright (c) Vintrack contributors. Portions adapted under the MIT License.
See THIRD_PARTY_NOTICES.md.
"""
from __future__ import annotations

from typing import Any
from urllib.parse import urljoin

import httpx

BASE = "https://api.vinted.se/svc-catalogue/items"
PER_PAGE = 96


def build_discovery_url(page: int) -> str:
    """Build Vintrack-style query-free newest-first discovery pages."""
    return str(httpx.URL(BASE).copy_add_param("order", "newest_first").copy_add_param("per_page", PER_PAGE).copy_add_param("currency", "SEK").copy_add_param("page", max(1, int(page))))


def _attribute_labels(value: Any, labels: dict[str, str]) -> str:
    values = value if isinstance(value, list) else [value]
    result = []
    for entry in values:
        if entry is None:
            continue
        if isinstance(entry, dict):
            title = entry.get("title") or entry.get("name") or entry.get("value")
            if title:
                result.append(str(title))
                continue
            entry = entry.get("id")
            if entry is None:
                continue
        key = str(entry)
        label = labels.get(key)
        if label:
            result.append(label)
        elif not key.isdigit():
            result.append(key)
    return ", ".join(dict.fromkeys(result))


def normalize_item(
    row: dict[str, Any],
    catalog_labels: dict[str, str] | None = None,
    filter_labels: dict[str, dict[str, str]] | None = None,
) -> dict[str, Any] | None:
    item_id = row.get("id")
    title = str(row.get("title") or "").strip()
    if item_id is None or not title:
        return None
    price_data = row.get("price") or {}
    amount = price_data.get("amount") if isinstance(price_data, dict) else price_data
    try:
        amount = float(amount) if amount is not None else None
    except (TypeError, ValueError):
        amount = None
    box = row.get("item_box") or {}
    second = str(box.get("second_line") or "")
    separator = second.rfind(" · ")
    size = str(row.get("size_title") or (second[:separator] if separator >= 0 else "")).strip()
    condition = str(row.get("status") or (second[separator + 3:] if separator >= 0 else "")).strip()
    user = row.get("user") or {}
    photo = row.get("photo") or {}
    url = str(row.get("url") or "")
    if url.startswith("/"):
        url = urljoin("https://www.vinted.se", url)
    if not url:
        url = f"https://www.vinted.se/items/{item_id}"
    catalog_labels = catalog_labels or {}
    filter_labels = filter_labels or {}
    raw_category = row.get("catalog") or row.get("catalog_title") or ""
    category_id = str(row.get("catalog_id") or (raw_category.get("id") if isinstance(raw_category, dict) else ""))
    category = raw_category.get("title", "") if isinstance(raw_category, dict) else raw_category
    # Prefer the official tree path so the chosen audience and parent
    # category remain distinguishable (for example men's jeans vs trousers).
    if category_id and catalog_labels.get(category_id):
        category = catalog_labels.get(category_id, "")
    country = user.get("country_title") or user.get("country") or user.get("location") or ""
    color = row.get("color_title") or row.get("color1_title") or row.get("color") or row.get("color1") or ""
    material = row.get("material_title") or row.get("material") or row.get("material_ids") or ""
    if isinstance(color, dict):
        color = color.get("title") or color.get("name") or color.get("value") or color.get("id") or ""
    if isinstance(material, dict):
        material = material.get("title") or material.get("name") or material.get("value") or material.get("id") or ""
    if not isinstance(color, str) or color.isdigit() or isinstance(color, list):
        color = _attribute_labels(color, filter_labels.get("color", {}))
    if not isinstance(material, str) or material.isdigit() or isinstance(material, list):
        material = _attribute_labels(material, filter_labels.get("material", {}))
    return {
        "platform": "Vinted", "source_id": str(item_id), "title": title,
        "description": str(row.get("description") or ""), "price": amount,
        "currency": str((price_data.get("currency_code") if isinstance(price_data, dict) else "SEK") or "SEK"),
        "image": photo.get("url") if isinstance(photo, dict) else None, "url": url,
        "brand": str(row.get("brand_title") or box.get("first_line") or "").strip() or None,
        "size": size or None, "condition": condition or None, "category": str(category),
        "category_id": category_id,
        "color": str(color), "material": str(material),
        "seller_country": str(country), "status": "unknown",
    }


def parse_page(
    data: dict[str, Any],
    catalog_labels: dict[str, str] | None = None,
    filter_labels: dict[str, dict[str, str]] | None = None,
) -> list[dict[str, Any]]:
    rows = data.get("items", [])
    if not isinstance(rows, list):
        return []
    result = []
    for row in rows:
        if isinstance(row, dict):
            item = normalize_item(row, catalog_labels, filter_labels)
            if item:
                result.append(item)
    return result


def extract_retry_after(response: httpx.Response) -> int | None:
    value = response.headers.get("retry-after", "")
    try:
        return max(1, min(3600, int(value)))
    except (TypeError, ValueError):
        return None
