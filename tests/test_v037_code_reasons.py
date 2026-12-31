from app.core.v041_lists import _select_suggested_candidates
from app.core.v041_scoring import assign_list_reasons, score_recipe


def _title(key, title, tmdb_id, genres=None, media_type="movie"):
    return {
        "title_key": key,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "title": title,
        "genres": genres or [],
        "overview": "",
        "library_added_at": "2020-01-01T00:00:00Z",
        "available": True,
        "on_demand": False,
    }


def _facts(key, tmdb_id, media_type="movie", **overrides):
    base = {
        "title_key": key,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "keywords": [],
        "genres": [],
        "cast_top8": [],
        "directors": [],
        "writers": [],
        "creators": [],
        "collection_id": None,
        "collection_name": None,
        "recommendations": [],
        "vote_count": 9000,
        "vote_average": 8.1,
        "overview": "",
    }
    base.update(overrides)
    return base


def _event(key, when, *, media_type="movie", episode_key=None, share=0.9):
    return {
        "event_id": f"e-{key}-{episode_key or ''}",
        "media_type": media_type,
        "title_key": key,
        "episode_key": episode_key,
        "started_at": when,
        "finish_share": share,
        "source": "playback_reporting",
        "is_tiny": False,
        "is_autoplay": False,
        "is_invalid": False,
    }


def _payload(library, facts, events):
    return {
        "username": "alex",
        "library_titles": library,
        "allowed_title_keys": None,
        "blocked_title_keys": [],
        "viewing": {
            "events": events,
            "titles": {event["title_key"]: {"first_real_start": event["started_at"]} for event in events},
        },
        "household": {},
        "tmdb_facts": facts,
        "cutoff_at": "2025-12-10T00:00:00Z",
    }


def _priority_payload():
    library = [
        _title("movie:1", "Heat", 1, ["Thriller"]),
        _title("movie:3", "Ronin", 3, ["Action"]),
        _title("movie:4", "Collateral", 4, ["Thriller"]),
        _title("movie:2", "Heat 2", 2, ["Thriller"]),
        _title("movie:5", "The Insider", 5, ["Drama"]),
        _title("movie:6", "Related Film", 6, ["Documentary"]),
        _title("movie:7", "Theme Cousin", 7, ["Thriller"]),
    ]
    facts = {
        "movie:1": _facts(
            "movie:1", 1,
            keywords=["heist", "crew"], genres=["Thriller"],
            cast_top8=["Al Pacino"], directors=["Michael Mann"],
            collection_id=500, collection_name="Heat Collection",
            recommendations=[6], overview="A crew plans a bank heist.",
        ),
        "movie:3": _facts("movie:3", 3, keywords=["spy"], genres=["Action"], cast_top8=["Robert De Niro"]),
        "movie:4": _facts("movie:4", 4, keywords=["hitman"], genres=["Thriller"], cast_top8=["Tom Cruise"]),
        "movie:2": _facts(
            "movie:2", 2,
            keywords=["heist", "crew"], genres=["Thriller"],
            cast_top8=["Al Pacino"], directors=["Michael Mann"],
            collection_id=500, collection_name="Heat Collection",
            overview="A crew plans another bank heist.",
        ),
        "movie:5": _facts(
            "movie:5", 5,
            keywords=["news"], genres=["Drama"],
            cast_top8=["Al Pacino"], overview="A newsroom drama.",
        ),
        "movie:6": _facts(
            "movie:6", 6,
            keywords=["archive"], genres=["Documentary"],
            cast_top8=["Al Pacino"], overview="An archive documentary.",
        ),
        "movie:7": _facts(
            "movie:7", 7,
            keywords=["heist", "crew"], genres=["Thriller"],
            overview="A crew plans another bank heist.",
        ),
    }
    events = [
        _event("movie:1", "2025-12-01T20:00:00Z"),
        _event("movie:3", "2025-11-01T20:00:00Z"),
        _event("movie:4", "2025-10-01T20:00:00Z"),
    ]
    return _payload(library, facts, events)


def test_code_made_reason_is_single_strongest_with_priority() -> None:
    result = score_recipe(_priority_payload(), username="alex")
    by_key = {item["title_key"]: item for item in result["titles"]}

    assert by_key["movie:2"]["reasons"] == ["Same franchise as Heat"]
    assert by_key["movie:6"]["reasons"] == ["Because you watched Heat"]
    assert by_key["movie:5"]["reasons"] == ["With Al Pacino from Heat"]
    # Theme match still names a watched title; Heat has reached the spread cap here.
    assert by_key["movie:7"]["reasons"][0].startswith("Because you watched ")
    for item in result["titles"]:
        assert len(item["reasons"]) == 1
        assert ";" not in item["reasons"][0]
        assert "votes" not in item["reasons"][0].lower()
        assert "rated" not in item["reasons"][0].lower()
    # With no earlier reasons consuming the spread, the strongest theme match is Heat.
    theme_payload = _priority_payload()
    theme_payload["allowed_title_keys"] = ["movie:7"]
    theme_result = score_recipe(theme_payload, username="alex")
    assert theme_result["titles"][0]["reasons"] == ["Because you watched Heat"]


def test_only_really_watched_titles_can_be_named() -> None:
    library = [
        _title("movie:1", "Real Film", 1, ["Drama"]),
        _title("movie:2", "Barely Film", 2, ["Comedy"]),
        _title("movie:5", "Barely Franchise", 5, ["Comedy"]),
        _title("tv:10", "One Ep Show", 10, ["Mystery"], "tv"),
        _title("tv:11", "One Ep Cousin", 11, ["Mystery"], "tv"),
        _title("tv:12", "Real Show", 12, ["Drama"], "tv"),
    ]
    facts = {
        "movie:1": _facts("movie:1", 1, keywords=["alpha"], genres=["Drama"], cast_top8=["Real Actor"]),
        "movie:2": _facts(
            "movie:2", 2, keywords=["barely"], genres=["Comedy"],
            cast_top8=["Barely Actor"], collection_id=700, collection_name="Barely Collection",
        ),
        "movie:5": _facts(
            "movie:5", 5, keywords=["barely"], genres=["Comedy"],
            cast_top8=["Barely Actor"], collection_id=700, collection_name="Barely Collection",
        ),
        "tv:10": _facts(
            "tv:10", 10, media_type="tv", keywords=["oneep"], genres=["Mystery"],
            creators=["Creator One"], cast_top8=["One Actor"],
        ),
        "tv:11": _facts(
            "tv:11", 11, media_type="tv", keywords=["oneep"], genres=["Mystery"],
            creators=["Creator One"], cast_top8=["One Actor"],
        ),
        "tv:12": _facts(
            "tv:12", 12, media_type="tv", keywords=["beta"], genres=["Drama"],
            creators=["Creator Real"], cast_top8=["Real Show Actor"],
        ),
    }
    events = [
        _event("movie:1", "2025-12-01T20:00:00Z", share=0.9),
        _event("movie:2", "2025-12-02T20:00:00Z", share=0.1),
        _event("tv:10", "2025-12-03T20:00:00Z", media_type="tv", episode_key="ep1", share=1.0),
        _event("tv:12", "2025-12-04T20:00:00Z", media_type="tv", episode_key="ep1", share=1.0),
        _event("tv:12", "2025-12-05T20:00:00Z", media_type="tv", episode_key="ep2", share=1.0),
    ]
    result = score_recipe(_payload(library, facts, events), username="alex")
    by_key = {item["title_key"]: item for item in result["titles"]}
    for key in ("movie:5", "tv:11"):
        reason = by_key[key]["reasons"][0]
        assert "Barely Film" not in reason
        assert "One Ep Show" not in reason
        assert reason in {"Available in your library", "Popular in the household"}


def test_person_rules_creator_wording_top_five_cast_and_no_writers() -> None:
    library = [
        _title("movie:1", "Heat", 1, ["Thriller"]),
        _title("movie:3", "Ronin", 3, ["Action"]),
        _title("tv:10", "Loved Show", 10, ["Drama"], "tv"),
        _title("movie:5", "Director Film", 5, ["Drama"]),
        _title("tv:11", "Creator Show", 11, ["Drama"], "tv"),
        _title("tv:12", "Writer Show", 12, ["Drama"], "tv"),
        _title("tv:13", "Sixth Actor Show", 13, ["Drama"], "tv"),
    ]
    facts = {
        "movie:1": _facts(
            "movie:1", 1, keywords=["heatx"], genres=["Thriller"],
            directors=["Director A"],
            cast_top8=["A1", "A2", "A3", "A4", "A5", "Sixth Actor", "Seventh Actor"],
        ),
        "movie:3": _facts("movie:3", 3, keywords=["ronin"], genres=["Action"]),
        "tv:10": _facts(
            "tv:10", 10, media_type="tv", keywords=["lovedshow"], genres=["Drama"],
            creators=["Creator B"], writers=["Writer A"],
            cast_top8=["B1", "B2", "B3", "B4", "B5", "Sixth Actor", "Seventh Actor"],
        ),
        "movie:5": _facts("movie:5", 5, keywords=["directorfilm"], genres=["Drama"], directors=["Director A"]),
        "tv:11": _facts("tv:11", 11, media_type="tv", keywords=["creatorshow"], genres=["Fantasy"], creators=["Creator B"]),
        "tv:12": _facts("tv:12", 12, media_type="tv", keywords=["writershow"], genres=["Fantasy"], writers=["Writer A"]),
        "tv:13": _facts(
            "tv:13", 13, media_type="tv", keywords=["sixthshow"], genres=["Fantasy"],
            cast_top8=["Sixth Actor"],
        ),
    }
    events = [
        _event("movie:1", "2025-12-01T20:00:00Z", share=0.9),
        _event("movie:3", "2025-12-01T20:00:00Z", share=0.9),
        _event("tv:10", "2025-12-02T20:00:00Z", media_type="tv", episode_key="ep1", share=1.0),
        _event("tv:10", "2025-12-03T20:00:00Z", media_type="tv", episode_key="ep2", share=1.0),
    ]
    result = score_recipe(_payload(library, facts, events), username="alex")
    by_key = {item["title_key"]: item for item in result["titles"]}
    assert by_key["movie:5"]["reasons"] == ["With Director A from Heat"]
    assert by_key["tv:11"]["reasons"] == ["From the creator of Loved Show"]
    assert by_key["tv:12"]["reasons"] == ["Available in your library"]
    assert by_key["tv:13"]["reasons"] == ["Available in your library"]


def test_spread_never_names_one_watched_title_more_than_three_times() -> None:
    library = [
        _title("movie:1", "Heat", 1, ["Thriller"]),
        _title("movie:3", "Alt Heat", 3, ["Thriller"]),
        _title("movie:4", "Third Heat", 4, ["Thriller"]),
    ]
    facts = {
        "movie:1": _facts("movie:1", 1, keywords=["heat"], genres=["Thriller"], collection_id=500, collection_name="Heat Collection"),
        "movie:3": _facts("movie:3", 3, keywords=["alt"], genres=["Thriller"], collection_id=500, collection_name="Heat Collection"),
        "movie:4": _facts("movie:4", 4, keywords=["third"], genres=["Thriller"], collection_id=500, collection_name="Heat Collection"),
    }
    candidates = []
    for pos in range(8):
        key = f"movie:{100 + pos}"
        title = f"Sequel {pos}"
        library.append(_title(key, title, 100 + pos, ["Thriller"]))
        facts[key] = _facts(
            key, 100 + pos, keywords=[f"seq{pos}"], genres=["Thriller"],
            collection_id=500, collection_name="Heat Collection",
        )
        candidates.append(key)
    events = [
        _event("movie:1", "2025-12-01T20:00:00Z", share=1.0),
        _event("movie:3", "2025-11-01T20:00:00Z", share=0.9),
        _event("movie:4", "2025-10-01T20:00:00Z", share=0.8),
    ]
    payload = _payload(library, facts, events)
    payload["allowed_title_keys"] = candidates
    result = score_recipe(payload, username="alex")
    names = {}
    for item in result["titles"]:
        reason = item["reasons"][0]
        assert reason.startswith("Same franchise as ")
        name = reason.removeprefix("Same franchise as ")
        names[name] = names.get(name, 0) + 1
    assert len(names) >= 2
    assert max(names.values()) <= 3


def test_starter_code_reasons_have_no_vote_counts_or_ratings() -> None:
    payload = _priority_payload()
    payload["viewing"] = {"events": [], "titles": {}}
    result = score_recipe(payload, username="alex")
    assert result["starter_list"] is True
    for item in result["titles"]:
        joined = "; ".join(item["reasons"])
        assert "vote" not in joined.lower()
        assert "rated" not in joined.lower()
        assert not any(char.isdigit() for char in joined)


def test_large_library_reasons_are_built_for_the_stored_list_only() -> None:
    library: list[dict] = []
    facts: dict[str, dict] = {}
    events: list[dict] = []
    watched_names: list[str] = []
    next_id = 1

    def add_title(key, title, media_type, tmdb_id, *, keywords=None, genres=None, watched=False):
        library.append(_title(key, title, tmdb_id, genres or [], media_type))
        facts[key] = _facts(
            key,
            tmdb_id,
            media_type=media_type,
            keywords=keywords or [],
            genres=genres or [],
        )
        if watched:
            watched_names.append(title)

    # 500 library titles: 10 watched movies + 10 watched shows (2 episodes each),
    # 20 movie and 20 show candidates matching one watched title's unique theme, and
    # 440 unrelated titles that must not consume the spread cap.
    for pos in range(10):
        key = f"movie:{next_id}"
        add_title(
            key, f"Watched Movie {pos}", "movie", next_id,
            keywords=[f"keyword-movie-{pos}"], genres=["Drama"], watched=True,
        )
        events.append(_event(key, "2025-12-01T20:00:00Z", share=1.0))
        next_id += 1
    for pos in range(10):
        key = f"tv:{next_id}"
        add_title(
            key, f"Watched Show {pos}", "tv", next_id,
            keywords=[f"keyword-show-{pos}"], genres=["Drama"], watched=True,
        )
        events.append(
            _event(key, "2025-12-01T20:00:00Z", media_type="tv", episode_key="ep1", share=1.0)
        )
        events.append(
            _event(key, "2025-12-02T20:00:00Z", media_type="tv", episode_key="ep2", share=1.0)
        )
        next_id += 1
    for pos in range(10):
        for copy in range(2):
            key = f"movie:{next_id}"
            add_title(
                key, f"Movie Match {pos}-{copy}", "movie", next_id,
                keywords=[f"keyword-movie-{pos}"], genres=["Drama"],
            )
            next_id += 1
    for pos in range(10):
        for copy in range(2):
            key = f"tv:{next_id}"
            add_title(
                key, f"Show Match {pos}-{copy}", "tv", next_id,
                keywords=[f"keyword-show-{pos}"], genres=["Drama"],
            )
            next_id += 1
    while len([item for item in library if item["media_type"] == "movie"]) < 250:
        key = f"movie:{next_id}"
        add_title(key, f"Unrelated Movie {next_id}", "movie", next_id, keywords=["unrelated"])
        next_id += 1
    while len([item for item in library if item["media_type"] == "tv"]) < 250:
        key = f"tv:{next_id}"
        add_title(key, f"Unrelated Show {next_id}", "tv", next_id, keywords=["unrelated"])
        next_id += 1
    assert len(library) == 500

    payload = _payload(library, facts, events)
    result = score_recipe(payload, username="alex", assign_reasons=False)
    selected = _select_suggested_candidates(result["titles"], 20)
    assert len(selected) == 40
    selected_keys = [str(item["title_key"]) for item in selected]
    reasons = assign_list_reasons(result, selected_keys)
    assert set(reasons) == set(selected_keys)

    watched_lookup = {name.casefold(): name for name in watched_names}
    named_counts: dict[str, int] = {}
    named_lines = 0
    for key in selected_keys:
        reason = reasons[key]
        matched = None
        for watched_title in sorted(watched_names, key=len, reverse=True):
            if watched_title.casefold() in reason.casefold():
                matched = watched_title
                break
        if matched is not None:
            named_lines += 1
            named_counts[matched] = named_counts.get(matched, 0) + 1
        assert "Available in your library" not in reason
    assert named_lines >= int(len(selected_keys) * 0.8)
    assert max(named_counts.values()) <= 3
    assert len(named_counts) >= 2
    assert all(name.casefold() in watched_lookup for name in named_counts)

    # Order and membership are identical when reasons are filled for every scored title.
    with_reasons = score_recipe(payload, username="alex", assign_reasons=True)
    assert [
        (item["title_key"], item["media_type"], item["rank"], item["score"])
        for item in with_reasons["titles"]
    ] == [
        (item["title_key"], item["media_type"], item["rank"], item["score"])
        for item in result["titles"]
    ]
    with_selected = _select_suggested_candidates(with_reasons["titles"], 20)
    assert [item["title_key"] for item in with_selected] == selected_keys
