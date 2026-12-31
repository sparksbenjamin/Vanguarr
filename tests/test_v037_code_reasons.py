from app.core.v041_scoring import score_recipe


def _title(key, title, tmdb_id, genres=None):
    return {
        "title_key": key,
        "media_type": "movie",
        "tmdb_id": tmdb_id,
        "title": title,
        "genres": genres or [],
        "overview": "",
        "library_added_at": "2020-01-01T00:00:00Z",
        "available": True,
        "on_demand": False,
    }


def _facts(key, tmdb_id, **overrides):
    base = {
        "title_key": key,
        "media_type": "movie",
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


def _event(key, when):
    return {
        "event_id": f"e-{key}",
        "media_type": "movie",
        "title_key": key,
        "episode_key": None,
        "started_at": when,
        "finish_share": 0.9,
        "source": "playback_reporting",
        "is_tiny": False,
        "is_autoplay": False,
        "is_invalid": False,
    }


def _payload():
    library = [
        _title("movie:1", "Heat", 1, ["Thriller"]),
        _title("movie:3", "Ronin", 3, ["Action"]),
        _title("movie:4", "Collateral", 4, ["Thriller"]),
        _title("movie:2", "Heat 2", 2, ["Thriller"]),
        _title("movie:5", "The Insider", 5, ["Drama"]),
        _title("movie:6", "Heist Cousin", 6, ["Thriller"]),
    ]
    facts = {
        "movie:1": _facts(
            "movie:1", 1,
            keywords=["heist", "crew"], genres=["Thriller"],
            cast_top8=["Al Pacino"], collection_id=500, collection_name="Heat Collection",
            overview="A crew plans a bank heist.",
        ),
        "movie:3": _facts("movie:3", 3, keywords=["spy"], genres=["Action"], cast_top8=["Robert De Niro"]),
        "movie:4": _facts("movie:4", 4, keywords=["hitman"], genres=["Thriller"], cast_top8=["Tom Cruise"]),
        "movie:2": _facts(
            "movie:2", 2,
            keywords=["heist", "crew"], genres=["Thriller"],
            cast_top8=["Al Pacino"], collection_id=500, collection_name="Heat Collection",
            overview="A crew plans another bank heist.",
        ),
        "movie:5": _facts("movie:5", 5, keywords=["news"], genres=["Drama"], cast_top8=["Al Pacino"]),
        "movie:6": _facts(
            "movie:6", 6,
            keywords=["heist", "crew"], genres=["Thriller"],
            overview="A crew plans another bank heist.",
        ),
    }
    events = [
        _event("movie:1", "2025-12-01T20:00:00Z"),
        _event("movie:3", "2025-11-01T20:00:00Z"),
        _event("movie:4", "2025-10-01T20:00:00Z"),
    ]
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


def test_code_made_reasons_name_franchise_person_and_watched_title() -> None:
    payload = _payload()
    result = score_recipe(payload, username="alex")
    by_key = {item["title_key"]: item for item in result["titles"]}

    franchise_reasons = by_key["movie:2"]["reasons"]
    assert franchise_reasons[0] == "Same franchise as Heat"
    assert any(reason.startswith("With Al Pacino from Heat") for reason in franchise_reasons)
    assert not any("votes" in reason.lower() for reason in franchise_reasons)

    person_reasons = by_key["movie:5"]["reasons"]
    assert person_reasons[0] == "With Al Pacino from Heat"
    assert not any("votes" in reason.lower() for reason in person_reasons)

    theme_reasons = by_key["movie:6"]["reasons"]
    assert theme_reasons[0] == "Because you watched Heat"
    assert not any("votes" in reason.lower() for reason in theme_reasons)


def test_starter_code_reasons_have_no_vote_counts_or_ratings() -> None:
    payload = _payload()
    payload["viewing"] = {"events": [], "titles": {}}
    result = score_recipe(payload, username="alex")
    assert result["starter_list"] is True
    for item in result["titles"]:
        joined = "; ".join(item["reasons"])
        assert "vote" not in joined.lower()
        assert "rated" not in joined.lower()
        assert not any(char.isdigit() for char in joined)
