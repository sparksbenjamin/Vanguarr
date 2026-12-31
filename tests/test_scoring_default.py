"""V-042: new installs start on the V-041 recipe; existing installs keep what they run."""

from __future__ import annotations

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.core.config_store import SettingsManager
from app.core.db import Base
from app.core.models import AppSetting
from app.core.settings import Settings


def _manager(
    tmp_path,
    *,
    seed: list[tuple[str, str]] | None = None,
    overrides: dict | None = None,
):
    tmp_path.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "vanguarr.db"
    engine = create_engine(
        f"sqlite:///{db_path}", connect_args={"check_same_thread": False}
    )
    Base.metadata.create_all(bind=engine)
    session_factory = sessionmaker(
        bind=engine, autoflush=False, autocommit=False, expire_on_commit=False
    )
    if seed:
        with session_factory() as session:
            for key, value in seed:
                session.add(AppSetting(key=key, value=value))
            session.commit()
    kwargs: dict = {
        "data_dir": tmp_path / "data",
        "profiles_dir": tmp_path / "profiles",
        "logs_dir": tmp_path / "logs",
        "log_file": tmp_path / "logs" / "vanguarr.log",
        "database_url": f"sqlite:///{db_path}",
        "jellyfin_base_url": "http://jellyfin.test",
        "jellyfin_api_key": "test-key",
    }
    kwargs.update(overrides or {})
    bootstrap = Settings(**kwargs)
    return SettingsManager(bootstrap, session_factory), session_factory


def _stored_scoring_version(session_factory) -> str | None:
    with session_factory() as session:
        row = session.scalar(select(AppSetting).where(AppSetting.key == "scoring_version"))
        return None if row is None else str(row.value)


def test_fresh_database_starts_on_the_v041_recipe(tmp_path) -> None:
    manager, session_factory = _manager(tmp_path)
    live = manager.sync_bootstrap_defaults()
    assert live.scoring_version == "v041_recipe"
    assert _stored_scoring_version(session_factory) == "v041_recipe"


def test_existing_database_without_saved_value_stays_on_baseline(tmp_path) -> None:
    manager, session_factory = _manager(
        tmp_path,
        seed=[("suggestions_limit", "7"), ("timezone", "America/New_York")],
    )
    live = manager.sync_bootstrap_defaults()
    assert live.scoring_version == "baseline"
    assert _stored_scoring_version(session_factory) == "baseline"


def test_saved_baseline_and_saved_recipe_both_survive(tmp_path) -> None:
    baseline_manager, baseline_factory = _manager(
        tmp_path / "baseline",
        seed=[("scoring_version", "baseline"), ("suggestions_limit", "7")],
    )
    assert baseline_manager.sync_bootstrap_defaults().scoring_version == "baseline"
    assert _stored_scoring_version(baseline_factory) == "baseline"

    recipe_manager, recipe_factory = _manager(
        tmp_path / "recipe",
        seed=[("scoring_version", "v041_recipe"), ("suggestions_limit", "7")],
    )
    assert recipe_manager.sync_bootstrap_defaults().scoring_version == "v041_recipe"
    assert _stored_scoring_version(recipe_factory) == "v041_recipe"


def test_environment_value_wins_on_a_fresh_database(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("SCORING_VERSION", "baseline")
    manager, session_factory = _manager(tmp_path)
    live = manager.sync_bootstrap_defaults()
    assert live.scoring_version == "baseline"
    assert _stored_scoring_version(session_factory) == "baseline"


def test_explicit_bootstrap_value_wins_on_a_fresh_database(tmp_path) -> None:
    manager, session_factory = _manager(
        tmp_path, overrides={"scoring_version": "baseline"}
    )
    live = manager.sync_bootstrap_defaults()
    assert live.scoring_version == "baseline"
    assert _stored_scoring_version(session_factory) == "baseline"


def test_second_start_changes_nothing(tmp_path) -> None:
    manager, session_factory = _manager(tmp_path)
    assert manager.sync_bootstrap_defaults().scoring_version == "v041_recipe"
    # Second start on the same database keeps the stored value.
    second = SettingsManager(manager.bootstrap_settings, session_factory)
    assert second.sync_bootstrap_defaults().scoring_version == "v041_recipe"
    assert _stored_scoring_version(session_factory) == "v041_recipe"

    # If the operator switches to baseline, later starts keep that choice.
    with session_factory() as session:
        row = session.scalar(select(AppSetting).where(AppSetting.key == "scoring_version"))
        row.value = "baseline"
        session.commit()
    third = SettingsManager(manager.bootstrap_settings, session_factory)
    assert third.sync_bootstrap_defaults().scoring_version == "baseline"
    assert _stored_scoring_version(session_factory) == "baseline"
