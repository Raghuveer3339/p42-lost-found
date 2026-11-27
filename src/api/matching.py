"""Matching model (pure functions, no AWS calls, easy to test and to modify live).

score = W_TEXT*text + W_LOC*location + W_DATE*date + W_ATTR*attributes
Hard filters: same category, found date not earlier than lost date, within a date window.
"""
import math
import os
import re
from datetime import date

STOP_WORDS = {"the", "a", "an", "and", "or", "of", "in", "on", "at", "to", "my", "is", "was", "with", "near",
              "for", "from", "it", "this", "that", "lost", "found", "has", "have", "had"}
_TOKEN_RE = re.compile(r"[a-z0-9]+")


def tokens(text):
    """Normalised keywords: lower case, stop-words removed, light stemming (trailing 's')."""
    out = set()
    for word in _TOKEN_RE.findall((text or "").lower()):
        if word in STOP_WORDS or len(word) < 2:
            continue
        if len(word) > 3 and word.endswith("s"):
            word = word[:-1]
        out.add(word)
    return out


def jaccard(a, b):
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def config():
    """Weights, threshold and window come from environment variables so they can be tuned without code changes."""
    return {
        "w_text": float(os.environ.get("W_TEXT", "0.40")),
        "w_loc": float(os.environ.get("W_LOC", "0.25")),
        "w_date": float(os.environ.get("W_DATE", "0.20")),
        "w_attr": float(os.environ.get("W_ATTR", "0.15")),
        "threshold": float(os.environ.get("MATCH_THRESHOLD", "0.60")),
        "window_days": int(os.environ.get("DATE_WINDOW_DAYS", "30")),
        "radius_km": float(os.environ.get("LOCATION_RADIUS_KM", "5")),
    }


def text_score(lost, found):
    a = tokens(lost.get("title", "") + " " + lost.get("description", ""))
    b = tokens(found.get("title", "") + " " + found.get("description", ""))
    return jaccard(a, b)


def location_score(lost, found, radius_km):
    if all(k in x for x in (lost, found) for k in ("latitude", "longitude")):
        d = haversine_km(float(lost["latitude"]), float(lost["longitude"]),
                         float(found["latitude"]), float(found["longitude"]))
        return max(0.0, 1.0 - d / radius_km)
    return jaccard(tokens(lost.get("locationText", "")), tokens(found.get("locationText", "")))


def date_score(lost, found, window_days):
    """Returns None when the date hard filter fails."""
    diff = (date.fromisoformat(found["eventDate"]) - date.fromisoformat(lost["eventDate"])).days
    if diff < 0 or diff > window_days:
        return None
    if diff <= 1:
        return 1.0
    return max(0.0, 1.0 - (diff - 1) / max(1, window_days - 1))


def attribute_score(lost, found):
    compared = matched = 0
    for key in ("color", "brand"):
        a, b = lost.get(key), found.get(key)
        if a and b:
            compared += 1
            matched += 1 if str(a).lower() == str(b).lower() else 0
    return matched / compared if compared else 0.0


def score_pair(lost, found, cfg=None):
    """Return {'score': float, 'breakdown': {...}} or None if a hard filter rejects the pair."""
    cfg = cfg or config()
    if lost.get("category") != found.get("category"):
        return None
    d = date_score(lost, found, cfg["window_days"])
    if d is None:
        return None
    t = text_score(lost, found)
    loc = location_score(lost, found, cfg["radius_km"])
    a = attribute_score(lost, found)
    total = cfg["w_text"] * t + cfg["w_loc"] * loc + cfg["w_date"] * d + cfg["w_attr"] * a
    return {
        "score": round(total, 4),
        "breakdown": {"text": round(t, 4), "location": round(loc, 4), "date": round(d, 4), "attributes": round(a, 4)},
    }
