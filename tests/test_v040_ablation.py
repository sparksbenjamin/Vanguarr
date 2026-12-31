import pytest

from app.core.scoring import get_variant
from app.core.v040_candidates import CANDIDATE_SOURCES
from app.core.v040_ranking import rank_part3_ablated
from app.judge import evaluate_export


def _candidate(title: str, tmdb_id: str, *, votes: int = 100) -> dict:
    return {
        "media_type": "movie",
        "media_id": int(tmdb_id),
        "title": title,
        "overview": "A clever crew plans a bank heist in Paris.",
        "genres": ["Thriller"],
        "rating": 7.5,
        "vote_count": votes,
        "popularity": 20.0,
        "release_date": "2020-05-01",
        "external_ids": {"tmdb": tmdb_id},
        "_library_item_id": f"item-{tmdb_id}",
        "_library_added_at": 1_700_000_000.0,
    }


def _context() -> dict:
    return {
        "username": "alex",
        "history": [
            {
                "Id": "movie-1001",
                "Name": "Loved Heist",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "1001"},
                "Genres": ["Thriller"],
                "Overview": "A clever crew plans a bank heist in Paris.",
                "UserData": {"LastPlayedDate": "2025-09-01T20:00:00Z"},
            }
        ],
        "hearts": [],
        "cutoff": 1_770_000_000.0,
        "users": [
            {
                "username": "sam",
                "history": [
                    {
                        "Name": "Heist Neighbour",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "2001"},
                        "UserData": {"LastPlayedDate": "2025-10-01T20:00:00Z"},
                    }
                ],
            }
        ],
        "metadata": {
            "1001": {
                "tmdb": "1001",
                "keywords": ["heist"],
                "cast": ["Jane Doe"],
                "recommendations": ["2001"],
            },
            "2001": {
                "tmdb": "2001",
                "keywords": ["heist"],
                "cast": ["Jane Doe"],
                "recommendations": ["1001"],
            },
            "2002": {"tmdb": "2002", "keywords": ["farm"], "cast": ["Other"]},
        },
        "movielens": lambda liked, ids: {"2001": 2.0},
    }


@pytest.mark.parametrize("dropped_source", CANDIDATE_SOURCES)
def test_each_ablation_variant_drops_only_its_source(dropped_source: str) -> None:
    variant = get_variant(f"v040_ablate_{dropped_source}")
    assert variant.rank_with_context is not None
    candidates = [
        _candidate("Heist Neighbour", "2001"),
        _candidate("Farm Film", "2002", votes=20),
    ]
    ranked = variant.rank_with_context({}, candidates, _context())
    assert len(ranked) == 2
    for candidate, score in ranked:
        features = candidate["recommendation_features"]
        assert features["v040_ablation_dropped"] == dropped_source
        weights = features["v040_source_weights"]
        assert weights[dropped_source] == 0.0
        assert sum(weights.values()) == pytest.approx(1.0)
        for source in CANDIDATE_SOURCES:
            if source == dropped_source:
                continue
            assert weights[source] == pytest.approx(1.0 / (len(CANDIDATE_SOURCES) - 1))
        assert features["score_breakdown"][dropped_source] == 0.0
        assert sum(features["score_breakdown"].values()) == pytest.approx(score)


def test_ablation_rejects_unknown_source() -> None:
    with pytest.raises(ValueError):
        rank_part3_ablated({}, [], {}, dropped_source="not_a_source")


def test_ablation_variants_are_judge_visible_movies_and_shows_apart() -> None:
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
                        "Overview": "A clever crew plans a bank heist in Paris.",
                        "UserData": {"LastPlayedDate": "2025-09-01T20:00:00Z"},
                    },
                    {
                        "Id": "show-1-a",
                        "SeriesName": "Old Show",
                        "Name": "Old Show ep 1",
                        "Type": "Episode",
                        "ProviderIds": {"Tmdb": "2001"},
                        "Genres": ["Drama"],
                        "UserData": {"LastPlayedDate": "2025-09-02T20:00:00Z"},
                    },
                    {
                        "Id": "movie-1002-b",
                        "Name": "Newly Watched",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "2002"},
                        "Genres": ["Drama"],
                        "UserData": {"LastPlayedDate": "2026-01-05T20:00:00Z"},
                    },
                    {
                        "Id": "show-2-b",
                        "SeriesName": "New Show",
                        "Name": "New Show ep 1",
                        "Type": "Episode",
                        "ProviderIds": {"Tmdb": "3002"},
                        "Genres": ["Comedy"],
                        "UserData": {"LastPlayedDate": "2026-01-06T20:00:00Z"},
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
            },
            {
                "Id": "item-2001",
                "Name": "Heist Neighbour",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "2001"},
                "Genres": ["Thriller"],
                "DateCreated": "2020-01-01T00:00:00Z",
            },
            {
                "Id": "item-2002",
                "Name": "Newly Watched",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "2002"},
                "Genres": ["Drama"],
                "DateCreated": "2020-01-01T00:00:00Z",
            },
            {
                "Id": "item-show-1",
                "Name": "Old Show",
                "Type": "Series",
                "ProviderIds": {"Tmdb": "2001"},
                "Genres": ["Drama"],
                "DateCreated": "2020-01-01T00:00:00Z",
            },
            {
                "Id": "item-show-2",
                "Name": "New Show",
                "Type": "Series",
                "ProviderIds": {"Tmdb": "3002"},
                "Genres": ["Comedy"],
                "DateCreated": "2020-01-01T00:00:00Z",
            },
        ],
    }
    variant_names = ["baseline", "v040_part3_candidates"] + [
        f"v040_ablate_{source}" for source in CANDIDATE_SOURCES
    ]
    report = evaluate_export(
        export,
        variant_names=variant_names,
        cutoff_days=(14,),
    )
    assert set(report["variants"]) == set(variant_names)
    expected_hidden = report["variants"]["baseline"]["summary"]["hidden_total"]
    for name in variant_names[1:]:
        assert report["variants"][name]["summary"]["hidden_total"] == expected_hidden
