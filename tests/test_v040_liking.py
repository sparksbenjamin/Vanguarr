from app.core.v040_liking import (
    liking_score_from_title,
    viewing_record_lookup,
    viewing_record_title_entries,
)
from app.core.v040_ranking import fit_ranking_weights
from app.judge import _build_parser, evaluate_export


def _viewing_record() -> dict:
    return {
        "generated_at": "2026-01-10T00:00:00",
        "timezone": "America/New_York",
        "people": {
            "alex": {
                "username": "alex",
                "titles": [
                    {
                        "title": "Loved Heist",
                        "media_type": "movie",
                        "first_watched": "2025-09-01T20:00:00",
                        "last_watched": "2025-09-01T22:00:00",
                        "minutes": 120.0,
                        "sessions": 1,
                        "share_finished": 1.0,
                        "finished_sessions": 1,
                        "rewatches": 0,
                        "status": "finished",
                    },
                    {
                        "title": "Dropped Farm",
                        "media_type": "movie",
                        "first_watched": "2025-11-01T20:00:00",
                        "last_watched": "2025-11-01T20:20:00",
                        "minutes": 20.0,
                        "sessions": 1,
                        "share_finished": 0.15,
                        "finished_sessions": 0,
                        "rewatches": 0,
                        "status": "dropped",
                    },
                    {
                        "title": "Paused Show",
                        "media_type": "tv",
                        "first_watched": "2025-12-01T20:00:00",
                        "last_watched": "2025-12-01T20:35:00",
                        "minutes": 35.0,
                        "sessions": 1,
                        "share_finished": 0.5,
                        "finished_sessions": 0,
                        "rewatches": 0,
                        "status": "paused",
                    },
                    {
                        "title": "Future Show",
                        "media_type": "tv",
                        "first_watched": "2026-01-08T20:00:00",
                        "last_watched": "2026-01-08T21:00:00",
                        "minutes": 60.0,
                        "sessions": 1,
                        "share_finished": 1.0,
                        "finished_sessions": 1,
                        "rewatches": 0,
                        "status": "finished",
                    },
                    {
                        "title": "Unknown Thing",
                        "media_type": "movie",
                        "status": "unknown",
                        "share_finished": None,
                        "finished_sessions": 0,
                    },
                ],
            }
        },
    }


def test_viewing_record_liking_score_is_graded_and_keeps_unknown_unknown() -> None:
    record = _viewing_record()
    titles = record["people"]["alex"]["titles"]
    finished = liking_score_from_title(titles[0])
    dropped = liking_score_from_title(titles[1])
    paused = liking_score_from_title(titles[2])
    unknown = liking_score_from_title(titles[4])

    assert unknown is None
    assert dropped is not None and dropped < 0.0
    assert finished is not None and finished > paused > 0.0
    assert 0.0 < paused < 1.0
    assert finished > 0.8


def test_viewing_record_lookup_maps_titles_and_respects_cutoff() -> None:
    record = _viewing_record()
    lookup = viewing_record_lookup(record, username="alex")
    assert "movie:loved heist" in lookup
    assert "movie:dropped farm" in lookup
    assert "tv:paused show" in lookup
    assert "tv:future show" in lookup
    assert "movie:unknown thing" not in lookup
    assert lookup["movie:loved heist"]["share_watched"] == 1.0
    assert 0.0 < lookup["movie:dropped farm"]["share_watched"] < 0.2
    assert lookup["movie:dropped farm"]["liking_score"] < 0.0

    cutoff_ts = 1767225600.0  # 2026-01-01T00:00:00Z
    earlier = viewing_record_lookup(record, username="alex", cutoff_ts=cutoff_ts)
    assert "tv:future show" not in earlier
    assert "movie:loved heist" in earlier
    assert len(viewing_record_title_entries(record, username="alex")) == 4


def test_part4_fit_uses_viewing_record_as_share_watched_target() -> None:
    record = {
        "people": {
            "alex": {
                "titles": [
                    {
                        "title": f"Movie {index}",
                        "media_type": "movie",
                        "first_watched": f"2025-09-{1 + index * 2:02d}T20:00:00",
                        "last_watched": f"2025-09-{1 + index * 2:02d}T21:30:00",
                        "share_finished": 0.9,
                        "finished_sessions": 1,
                        "rewatches": 0,
                        "status": "finished",
                    }
                    for index in (2, 3, 4, 5)
                ]
            }
        }
    }
    lookup = viewing_record_lookup(record, username="alex", cutoff_ts=1_770_000_000.0)
    history = [
        {
            "Id": f"movie-{index}",
            "Name": f"Movie {index}",
            "Type": "Movie",
            "Genres": ["Thriller"],
            "Overview": "A clever crew plans a bank heist in Paris.",
            "UserData": {"LastPlayedDate": f"2025-09-{1 + index * 2:02d}T20:00:00Z"},
        }
        for index in range(6)
    ]
    candidates = [
        {
            "media_type": "movie",
            "media_id": index + 1,
            "title": f"Movie {index}",
            "overview": "A clever crew plans a bank heist in Paris.",
            "genres": ["Thriller"],
            "rating": 7.5,
            "vote_count": 100,
            "popularity": 10.0,
            "release_date": "2020-01-01",
            "external_ids": {"tmdb": str(index + 1)},
            "_library_added_at": 1_577_836_800.0,
        }
        for index in range(12)
    ]
    context = {
        "username": "alex",
        "history": history,
        "hearts": [],
        "cutoff": 1_770_000_000.0,
        "users": [],
        "metadata": {},
        "movielens": None,
        "library_candidates": candidates,
        "viewing_record": lookup,
    }
    fit = fit_ranking_weights(context, candidates)
    assert fit["movie"]["target_mode"] == "enjoyment"


def test_judge_accepts_viewing_record_option_and_runs_part4() -> None:
    parser = _build_parser()
    parsed = parser.parse_args(
        [
            "evaluate",
            "--export",
            "export.json",
            "--variants",
            "v040_part4_ranking",
            "--viewing-record",
            "viewing-record.json",
        ]
    )
    assert parsed.viewing_record is not None

    export = {
        "schema": "vanguarr.judge.export.v1",
        "exported_at": "2026-01-10T00:00:00Z",
        "users": [
            {
                "username": "alex",
                "history": [
                    {
                        "Id": "movie-1-a",
                        "Name": "Loved Heist",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "1001"},
                        "Genres": ["Thriller"],
                        "Overview": "A clever crew plans a bank heist in Paris.",
                        "UserData": {"LastPlayedDate": "2025-09-01T20:00:00Z"},
                    },
                    {
                        "Id": "movie-1-b",
                        "Name": "Newly Watched",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "2002"},
                        "Genres": ["Drama"],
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
        ],
    }
    report = evaluate_export(
        export,
        variant_names=["v040_part4_ranking"],
        cutoff_days=(14,),
        viewing_record=_viewing_record(),
    )
    assert report["variants"]["v040_part4_ranking"]["summary"]["hidden_total"] == 1
