from app.api.history_limit import trim_history_to_title_limit
from app.core.scoring import get_variant
from app.core.scoring_history import build_full_history_decayed_profile, decay_weight


def _movie_play(title: str, tmdb_id: int, genre: str, when: str) -> dict:
    return {
        "Name": title,
        "Type": "Movie",
        "ProviderIds": {"Tmdb": str(tmdb_id)},
        "Genres": [genre],
        "CommunityRating": 7.5,
        "ProductionYear": 2020,
        "UserData": {"LastPlayedDate": when},
    }


def test_decay_weight_halves_every_half_life() -> None:
    newest = 1_800_000_000.0
    assert decay_weight(newest, newest) == 1.0
    assert decay_weight(newest - 90 * 86400, newest, 90) == 0.5
    assert decay_weight(newest - 180 * 86400, newest, 90) == 0.25
    assert decay_weight(newest - 30 * 86400, newest, 30) == 0.5


def test_full_history_decayed_profile_uses_all_history_and_damps_old_plays() -> None:
    history = [
        _movie_play(f"Old Movie {index}", 5000 + index, "OldGenre", "2024-01-01T20:00:00Z")
        for index in range(45)
    ]
    history.extend(
        _movie_play(f"New Movie {index}", 6000 + index, "NewGenre", "2026-01-08T20:00:00Z")
        for index in range(5)
    )

    baseline_profile = get_variant("baseline").build_profile("alex", history, [])
    decayed_profile = build_full_history_decayed_profile("alex", history, [])

    assert baseline_profile["primary_genres"][0] == "OldGenre"
    assert decayed_profile["primary_genres"][0] == "NewGenre"
    assert decayed_profile["unique_titles"] == 50
    assert decayed_profile["primary_genres"][0] != baseline_profile["primary_genres"][0]


def test_trim_history_to_title_limit_keeps_every_episode_of_newest_titles() -> None:
    history = [
        {"Name": "A episode 1", "SeriesName": "Show A", "Type": "Episode"},
        {"Name": "B", "Type": "Movie"},
        {"Name": "A episode 2", "SeriesName": "Show A", "Type": "Episode"},
        {"Name": "C episode 1", "SeriesName": "Show C", "Type": "Episode"},
    ]

    trimmed = trim_history_to_title_limit(history, 2)

    assert [item["Name"] for item in trimmed] == ["A episode 1", "B", "A episode 2"]
    assert trim_history_to_title_limit(history, None) == history
