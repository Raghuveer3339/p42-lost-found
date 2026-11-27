import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "api"))

import matching  # noqa: E402

CFG = {"w_text": 0.40, "w_loc": 0.25, "w_date": 0.20, "w_attr": 0.15, "threshold": 0.60,
       "window_days": 30, "radius_km": 5}

LOST = {"category": "wallet", "title": "Black leather wallet", "description": "student ID card", "color": "black",
        "locationText": "Library UPES", "eventDate": "2026-10-10"}
FOUND = {"category": "wallet", "title": "Black wallet", "description": "leather wallet with ID card", "color": "black",
         "locationText": "Library UPES", "eventDate": "2026-10-11"}


def test_tokens_remove_stop_words_and_stem():
    assert matching.tokens("The Black wallets") == {"black", "wallet"}


def test_similar_items_score_above_threshold():
    r = matching.score_pair(LOST, FOUND, CFG)
    assert r["score"] >= 0.60
    assert r["breakdown"]["attributes"] == 1.0


def test_different_category_rejected():
    assert matching.score_pair(LOST, {**FOUND, "category": "bag"}, CFG) is None


def test_found_before_lost_rejected():
    assert matching.score_pair(LOST, {**FOUND, "eventDate": "2026-10-09"}, CFG) is None


def test_outside_window_rejected():
    assert matching.score_pair(LOST, {**FOUND, "eventDate": "2026-12-30"}, CFG) is None


def test_date_score_falls_linearly():
    assert matching.date_score(LOST, {**FOUND, "eventDate": "2026-10-11"}, 30) == 1.0
    assert 0 < matching.date_score(LOST, {**FOUND, "eventDate": "2026-10-20"}, 30) < 1.0
    assert matching.date_score(LOST, {**FOUND, "eventDate": "2026-11-09"}, 30) == 0.0


def test_location_uses_distance_when_coordinates_exist():
    a = {**LOST, "latitude": 30.0, "longitude": 78.0}
    near = {**FOUND, "latitude": 30.0, "longitude": 78.0}
    far = {**FOUND, "latitude": 31.0, "longitude": 78.0}
    assert matching.location_score(a, near, 5) == 1.0
    assert matching.location_score(a, far, 5) == 0.0


def test_weights_are_configurable_by_environment(monkeypatch):
    monkeypatch.setenv("W_TEXT", "1.0")
    monkeypatch.setenv("W_LOC", "0")
    monkeypatch.setenv("W_DATE", "0")
    monkeypatch.setenv("W_ATTR", "0")
    cfg = matching.config()
    r = matching.score_pair(LOST, FOUND, cfg)
    assert r["score"] == r["breakdown"]["text"]
