"""Tags and order in the catalog (DESIGN_LOG D44)."""


from .test_catalog import ALAN, NOW, PORT, _private_work, api  # noqa: F401


def _catalog(api, who, **asked):  # noqa: F811
    r = api.get("/api/v2/catalog", params={"limit": 500, **asked}, headers=who)
    assert r.status_code == 200, r.text
    return r.json()


def _tags(api, who):  # noqa: F811
    return {t["tag"]: t["works"] for t in api.get("/api/v2/catalog/tags", headers=who).json()}


def _tag(api, who, **by_work):  # noqa: F811
    for work_id, tags in by_work.items():
        api.put(f"/api/v2/library/{work_id}", headers=who)
        assert api.put(f"/api/v2/library/{work_id}/tags", headers=who, json={"tags": tags}).status_code == 200


def test_must_have_and_must_not_have(api):  # noqa: F811
    works = [w["id"] for w in _catalog(api, ALAN)["works"]]
    _tag(api, ALAN, **{w: [] for w in works})
    a, b, *others = works
    _tag(api, ALAN, **{a: ["chinese", "cultivation"], b: ["chinese"]})
    assert _tags(api, ALAN) == {"chinese": 2, "cultivation": 1}
    found = lambda **asked: {w["id"] for w in _catalog(api, ALAN, **asked)["works"]}  # noqa: E731
    assert found(tag="chinese") == {a, b} and found(tag=["chinese", "cultivation"]) == found(tag=["cultivation"] * 2) == {a}
    assert found(tag="chinese", without="cultivation") == {b} and found(without=["chinese", "cultivation"]) == set(others)
    assert found(tag="unknown") == set() and _catalog(api, ALAN, tag="chinese", limit=1)["total"] == 2
    assert {w["id"]: w["tags"] for w in _catalog(api, ALAN)["works"]}[a] == ["chinese", "cultivation"]


def test_tags_are_the_callers_own(api):  # noqa: F811
    a = _catalog(api, PORT)["works"][0]["id"]
    _tag(api, ALAN, **{a: ["alans"]})
    assert "alans" not in _tags(api, PORT) and _catalog(api, PORT, tag="alans")["total"] == 0
    assert _catalog(api, PORT, without="alans")["total"] == _catalog(api, PORT)["total"]
    assert all("alans" not in w["tags"] for w in _catalog(api, PORT)["works"])


def test_a_tag_goes_with_the_book_off_the_shelf(api):  # noqa: F811
    a = _catalog(api, PORT)["works"][0]["id"]
    api.put(f"/api/v2/library/{a}", headers=ALAN)
    api.put(f"/api/v2/library/{a}/tags", headers=ALAN, json={"tags": ["only here"]})
    api.delete(f"/api/v2/library/{a}", headers=ALAN)
    assert "only here" not in _tags(api, ALAN) and _catalog(api, ALAN, tag="only here")["total"] == 0


def test_sorting(api):  # noqa: F811
    _private_work(api)
    by_title = [w["title"].lower() for w in _catalog(api, ALAN)["works"]]
    assert by_title == sorted(by_title)
    longest = [w["sections"] for w in _catalog(api, ALAN, sort="longest")["works"]]
    assert longest == sorted(longest, reverse=True) and len(set(longest)) > 1
    assert _catalog(api, ALAN, sort="newest")["works"][0]["id"] == "priv"      # the fixture's books are older
    assert _catalog(api, ALAN, sort="oldest")["works"][-1]["id"] == "priv"
    api.put("/api/v2/library/priv", headers=ALAN)
    api.put("/api/v2/library/priv/progress", headers=ALAN, json={"section_id": "priv-s1", "position_s": 1})
    assert _catalog(api, ALAN, sort="played")["works"][0]["id"] == "priv"
    assert api.get("/api/v2/catalog?sort=random", headers=ALAN).status_code == 422
