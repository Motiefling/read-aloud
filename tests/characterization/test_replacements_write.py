"""Characterization: find/replace rules and how they flip chapter staleness.

Describes CURRENT behavior, including quirks.
"""

from .fixture_data import LONG, SHORT

RULES = "/api/novels/{novel_id}/replacements/{kind}"
RULE = "/api/replacements/{kind}/{rule_id}"


def test_create_rules(env):
    api = env.api
    api.call("POST", RULES, novel_id=LONG, kind="post", json={"find_text": "Mo", "replace_text": "Moh"})
    api.call("POST", RULES, novel_id=SHORT, kind="pre",
             json={"find_text": "林", "replace_text": "Lin", "is_global": True})
    api.call("POST", RULES, note="empty replacement", novel_id=LONG, kind="post",
             json={"find_text": "um"})
    api.call("POST", RULES, note="empty find", novel_id=LONG, kind="post", json={"find_text": ""})
    api.call("POST", RULES, note="unknown novel is accepted", novel_id="missing-novel",
             kind="post", json={"find_text": "a", "replace_text": "b"})
    api.call("POST", RULES, note="unknown kind", novel_id=LONG, kind="mid", json={"find_text": "a"})
    api.call("GET", "/api/novels/{novel_id}/chapters/{chapter_num}",
             note="new rules make stamped chapters stale", novel_id=LONG, chapter_num=1)
    api.call("GET", "/api/novels/{novel_id}/chapters/{chapter_num}", novel_id=SHORT, chapter_num=1)
    env.snapshot()


def test_update_rules(env):
    api = env.api
    api.call("PATCH", RULE, kind="post", rule_id="post-long-1", json={"replace_text": "Yay Mo"})
    api.call("PATCH", RULE, note="promote to global", kind="post", rule_id="post-short-1",
             json={"is_global": True})
    api.call("PATCH", RULE, note="demote a global: refused", kind="post", rule_id="post-global-1",
             json={"is_global": False})
    api.call("PATCH", RULE, note="no fields", kind="pre", rule_id="pre-long-1", json={})
    api.call("PATCH", RULE, note="wrong kind for this id", kind="pre", rule_id="post-long-1",
             json={"replace_text": "x"})
    api.call("PATCH", RULE, kind="post", rule_id="missing-rule", json={"replace_text": "x"})
    api.call("GET", RULES, novel_id=LONG, kind="post")
    env.snapshot()


def test_delete_rules(env):
    api = env.api
    api.call("DELETE", RULE, kind="pre", rule_id="pre-global-1")
    api.call("DELETE", RULE, note="already deleted", kind="pre", rule_id="pre-global-1")
    api.call("DELETE", RULE, note="unknown kind", kind="mid", rule_id="pre-long-1")
    api.call("GET", "/api/novels/{novel_id}/chapters/{chapter_num}",
             note="removing a rule also makes chapters stale", novel_id=LONG, chapter_num=1)
    env.snapshot()
