from app.core.scoring import get_variant
from app.core.v040_candidates import (
    CANDIDATE_SOURCES,
    candidate_pick_sources,
    candidate_source_scores,
    metadata_for_item,
)
from app.judge import evaluate_export


def _candidate(
    title: str,
    tmdb_id: str,
    *,
    genres: list[str] | None = None,
    overview: str = "A crew plans a bank heist.",
    votes: int = 100,
    added_at: float = 1_700_000_000.0,
) -> dict:
    return {
        "media_type": "movie",
        "media_id": int(tmdb_id),
        "title": title,
        "overview": overview,
        "genres": genres or ["Thriller"],
        "rating": 7.5,
        "vote_count": votes,
        "popularity": 20.0,
        "release_date": "2020-05-01",
        "external_ids": {"tmdb": tmdb_id},
        "_library_item_id": f"item-{tmdb_id}",
        "_library_added_at": added_at,
    }


def _liked_history(when: str = "2025-10-01T20:00:00Z") -> list[dict]:
    return [
        {
            "Id": "movie-1001-history",
            "Name": "Loved Heist",
            "Type": "Movie",
            "ProviderIds": {"Tmdb": "1001"},
            "Genres": ["Thriller"],
            "Overview": "A crew plans a bank heist in Paris.",
            "CommunityRating": 8.2,
            "ProductionYear": 2018,
            "UserData": {"LastPlayedDate": when},
        }
    ]


def _metadata() -> dict:
    return {
        "1001": {
            "tmdb": "1001",
            "kind": "movie",
            "keywords": ["heist", "crew"],
            "cast": ["Jane Doe"],
            "crew": ["Director A"],
            "collection": "Heist Series",
            "recommendations": ["2001"],
            "votes": 500,
            "avg": 8.1,
        },
        "2001": {
            "tmdb": "2001",
            "kind": "movie",
            "keywords": ["heist", "crew"],
            "cast": ["Jane Doe"],
            "crew": ["Director A"],
            "collection": "Heist Series",
            "recommendations": ["1001"],
            "votes": 300,
            "avg": 7.9,
        },
        "2002": {
            "tmdb": "2002",
            "kind": "movie",
            "keywords": ["farm"],
            "cast": ["Someone Else"],
            "crew": ["Other Studio"],
            "recommendations": [],
            "votes": 20,
            "avg": 6.0,
        },
        "2003": {
            "tmdb": "2003",
            "kind": "movie",
            "keywords": ["space"],
            "cast": ["Nobody"],
            "crew": ["Another Studio"],
            "recommendations": [],
            "votes": 1000,
            "avg": 7.0,
        },
    }


def test_part3_candidate_sources_record_every_source_and_provenance() -> None:
    candidates = [
        _candidate("Heist Neighbour", "2001", votes=300),
        _candidate("Household Pick", "2002", votes=20, added_at=1_700_000_000.0 + 86400.0),
        _candidate("MovieLens Pick", "2003", votes=1000),
    ]
    context = {
        "username": "alex",
        "history": _liked_history(),
        "hearts": [],
        "cutoff": 1_770_000_000.0,
        "users": [
            {
                "username": "sam",
                "history": [
                    {
                        "Name": "Household Pick",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "2002"},
                        "UserData": {"LastPlayedDate": "2025-11-01T20:00:00Z"},
                    }
                ],
            }
        ],
        "metadata": _metadata(),
        "movielens": lambda liked, candidate_ids: {"2003": 3.0} if "2003" in candidate_ids else {},
    }

    scores = candidate_source_scores(candidates, context=context)
    heist = scores[("movie", "heist neighbour")]
    household = scores[("movie", "household pick")]
    movielens = scores[("movie", "movielens pick")]

    assert set(heist) == set(CANDIDATE_SOURCES)
    assert heist["franchise_cast_theme"] > movielens["franchise_cast_theme"]
    assert heist["tmdb_recommendations"] > 0
    assert household["household"] == 1.0
    assert movielens["similar_taste_people"] == 3.0
    assert movielens["popular"] > heist["popular"] > household["popular"]
    assert household["new"] > heist["new"]
    assert "franchise_cast_theme" in candidate_pick_sources(heist)
    assert "tmdb_recommendations" in candidate_pick_sources(heist)
    assert "household" in candidate_pick_sources(household)
    assert "similar_taste_people" in candidate_pick_sources(movielens)
    assert "popular" in candidate_pick_sources(movielens)
    assert "new" in candidate_pick_sources(household)


def test_part3_candidate_sources_work_without_optional_metadata_or_movielens() -> None:
    candidates = [
        _candidate(
            "Genre Match",
            "3001",
            genres=["Thriller"],
            overview="A crew plans a bank heist in Paris.",
        ),
        _candidate(
            "Genre Mismatch",
            "3002",
            genres=["Documentary"],
            overview="A quiet garden film.",
            added_at=1_700_000_000.0 + 86400.0,
        ),
    ]
    scores = candidate_source_scores(
        candidates,
        context={
            "username": "alex",
            "history": _liked_history(),
            "hearts": [],
            "cutoff": 1_770_000_000.0,
            "users": [],
        },
    )
    match = scores[("movie", "genre match")]
    mismatch = scores[("movie", "genre mismatch")]
    assert match["franchise_cast_theme"] > mismatch["franchise_cast_theme"]
    assert match["tmdb_recommendations"] == 0.0
    assert match["similar_taste_people"] == 0.0
    assert match["popular"] > 0
    assert mismatch["new"] > match["new"]


def test_part3_variant_attaches_source_provenance_to_ranked_candidates() -> None:
    variant = get_variant("v040_part3_candidates")
    assert variant.rank_with_context is not None
    candidates = [
        _candidate("Heist Neighbour", "2001"),
        _candidate("MovieLens Pick", "2003", votes=1000),
    ]
    context = {
        "username": "alex",
        "history": _liked_history(),
        "hearts": [],
        "cutoff": 1_770_000_000.0,
        "users": [],
        "metadata": _metadata(),
        "movielens": lambda liked, ids: {"2003": 3.0},
    }
    ranked = variant.rank_with_context({}, candidates, context)
    assert len(ranked) == 2
    for candidate, _score in ranked:
        features = candidate["recommendation_features"]
        assert set(features["v040_source_scores"]) == set(CANDIDATE_SOURCES)
        assert features["v040_pick_sources"]
        assert set(features["score_breakdown"]) == set(CANDIDATE_SOURCES)
        assert features["v040_pick_sources"]
    by_title = {candidate["title"]: features for candidate, _ in ranked for features in [candidate["recommendation_features"]]}
    assert "franchise_cast_theme" in by_title["Heist Neighbour"]["v040_pick_sources"]
    assert "similar_taste_people" in by_title["MovieLens Pick"]["v040_pick_sources"]


def test_part3_variant_is_judge_visible() -> None:
    export = {
        "schema": "vanguarr.judge.export.v1",
        "exported_at": "2026-01-10T00:00:00Z",
        "users": [
            {
                "username": "alex",
                "history": [
                    {
                        "Id": "movie-1001-a",
                        "Name": "Loved Heist",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "1001"},
                        "Genres": ["Thriller"],
                        "Overview": "A crew plans a bank heist in Paris.",
                        "UserData": {"LastPlayedDate": "2025-09-01T20:00:00Z"},
                    },
                    {
                        "Id": "movie-1001-b",
                        "Name": "Newly Watched",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "2002"},
                        "Genres": ["Drama"],
                        "Overview": "A farm story.",
                        "UserData": {"LastPlayedDate": "2026-01-05T20:00:00Z"},
                    },
                ],
                "hearts": [],
            }
        ],
        "library": [
            {
                "Id": "item-1001",
                "Name": "Loved Heist",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "1001"},
                "Genres": ["Thriller"],
                "DateCreated": "2020-01-01T00:00:00Z",
                "Overview": "A crew plans a bank heist in Paris.",
            },
            {
                "Id": "item-2001",
                "Name": "Heist Neighbour",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "2001"},
                "Genres": ["Thriller"],
                "DateCreated": "2020-01-01T00:00:00Z",
                "Overview": "A crew plans a bank heist.",
            },
            {
                "Id": "item-2002",
                "Name": "Newly Watched",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "2002"},
                "Genres": ["Drama"],
                "DateCreated": "2020-01-01T00:00:00Z",
                "Overview": "A farm story.",
            },
        ],
    }
    report = evaluate_export(
        export,
        variant_names=["baseline", "v040_part3_candidates"],
        cutoff_days=(14,),
        metadata=_metadata(),
    )
    assert "v040_part3_candidates" in report["variants"]
    assert (
        report["variants"]["v040_part3_candidates"]["summary"]["hidden_total"]
        == report["variants"]["baseline"]["summary"]["hidden_total"]
    )
    assert metadata_for_item(
        {"external_ids": {"tmdb": "2001"}}, {str(key): value for key, value in _metadata().items()}
    )
