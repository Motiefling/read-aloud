from datetime import timedelta

import pytest

from readaloud.base import ids
from readaloud.base.clock import FakeClock, format_ts, parse_ts


def test_block_ids_round_trip():
    assert ids.block_id(12, 37) == "s0012.b0037"
    assert ids.parse_block_id("s0012.b0037") == (12, 37)
    assert ids.parse_block_id(ids.block_id(12345, 2)) == (12345, 2)
    with pytest.raises(ValueError):
        ids.parse_block_id("s12.b3")
    with pytest.raises(ValueError):
        ids.block_id(-1, 0)


def test_stable_ids_are_deterministic_and_distinct():
    assert ids.stable_id("entry", "u", "w") == ids.stable_id("entry", "u", "w")
    assert ids.stable_id("entry", "u", "w") != ids.stable_id("entry", "uw", "")
    assert ids.new_id() != ids.new_id()


def test_content_hash_ignores_key_order():
    assert ids.content_hash({"a": 1, "b": [1, 2]}) == ids.content_hash({"b": [1, 2], "a": 1})
    assert ids.content_hash("x").startswith("sha256:")
    assert ids.content_hash("x") == ids.content_hash(b"x")


def test_legacy_hash_wrapping():
    assert ids.legacy_hash("abc") == "legacy:abc"
    assert ids.legacy_hash(None) == "legacy:none"
    assert ids.unwrap_legacy_hash("legacy:abc") == "abc"
    assert ids.unwrap_legacy_hash("legacy:none") is None
    assert ids.unwrap_legacy_hash("sha256:abc") is None
    assert ids.unwrap_legacy_hash(None) is None


def test_timestamps_match_sqlite_current_timestamp_format():
    t = parse_ts("2025-01-04 10:00:00")
    assert format_ts(t) == "2025-01-04 10:00:00"
    assert format_ts(parse_ts("2025-01-04T10:00:00.123")) == "2025-01-04 10:00:00"


def test_fake_clock_only_moves_when_told():
    c = FakeClock("2026-01-01 00:00:00")
    assert format_ts(c.now()) == "2026-01-01 00:00:00"
    c.advance(seconds=90)
    assert format_ts(c.now()) == "2026-01-01 00:01:30"
    c.advance(minutes=1)
    assert c.now() - parse_ts("2026-01-01 00:00:00") == timedelta(seconds=150)
