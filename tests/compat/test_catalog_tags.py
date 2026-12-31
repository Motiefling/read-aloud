"""Tags in the catalog (DESIGN_LOG D44): the sites' genres in English and the caller's own tags."""

from .test_catalog import ALAN, NOW, PORT, _private_work, api  # noqa: F401


def _catalog(api, who, **asked):  # noqa: F811
    r = api.get("/api/v2/catalog", params={"limit": 500, **asked}, headers=who)
    assert r.status_code == 200, r.text
    return r.json()


def _tags(api, who):  # noqa: F811
    return {t["tag"]: t["works"] for t in api.get("/api/v2/catalog/tags", headers=who).json()}


def _genres(api, **by_work):  # noqa: F811
    with api.deps.store.session() as s:
        for work_id, genres in by_work.items():
            s.works.add_genres(work_id, genres)


def test_genres_and_own_tags_are_one_list(api):  # noqa: F811
    a, b, *_ = [w["id"] for w in _catalog(api, PORT)["works"]]
    _genres(api, **{a: ("都市言情",), b: ("都市", "其他")})
    for work_id, tags in ((a, ["urban", "slow burn"]), (b, [])):
        api.put(f"/api/v2/library/{work_id}", headers=ALAN)
        api.put(f"/api/v2/library/{work_id}/tags", headers=ALAN, json={"tags": tags})
    shown = {w["id"]: w["tags"] for w in _catalog(api, ALAN)["works"]}
    assert shown[a] == ["urban", "romance", "slow burn"] and shown[b] == ["urban"]
    assert _tags(api, ALAN)["urban"] == 2 and _tags(api, ALAN)["slow burn"] == 1
    for tag, n in _tags(api, ALAN).items():
        found = _catalog(api, ALAN, tag=tag)
        assert found["total"] == n and all(tag in w["tags"] for w in found["works"]), tag


def test_somebody_elses_tags_and_private_books_stay_out(api):  # noqa: F811
    _private_work(api)
    _genres(api, priv=("武侠",))
    api.put("/api/v2/library/priv", headers=ALAN)
    api.put("/api/v2/library/priv/tags", headers=ALAN, json={"tags": ["secret"]})
    assert _tags(api, ALAN)["wuxia"] == _tags(api, ALAN)["secret"] == 1
    assert not {"wuxia", "secret"} & set(_tags(api, PORT))
    assert _catalog(api, PORT, tag="secret")["total"] == _catalog(api, PORT, tag="wuxia")["total"] == 0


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
    assert api.get("/api/v2/catalog?sort=random", headers=ALAN).status_code == 422
