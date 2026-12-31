from sqlalchemy import create_engine, inspect, text

from app.core import db as db_module


OLD_SCHEMA_SQL = [
    """
    CREATE TABLE llm_provider_configs (
        id INTEGER PRIMARY KEY,
        created_at DATETIME,
        updated_at DATETIME,
        name VARCHAR(255),
        provider VARCHAR(64),
        model VARCHAR(255),
        priority INTEGER,
        enabled BOOLEAN,
        api_base TEXT,
        api_key TEXT,
        timeout_seconds INTEGER
    )
    """,
    """
    CREATE TABLE task_runs (
        id INTEGER PRIMARY KEY,
        engine VARCHAR(64),
        status VARCHAR(32),
        started_at DATETIME,
        finished_at DATETIME,
        summary TEXT
    )
    """,
    """
    CREATE TABLE library_media (
        id INTEGER PRIMARY KEY,
        created_at DATETIME,
        updated_at DATETIME,
        source_provider VARCHAR(32),
        media_server_id VARCHAR(128),
        media_type VARCHAR(32),
        title VARCHAR(255),
        sort_title VARCHAR(255),
        overview TEXT,
        production_year INTEGER,
        release_date VARCHAR(64),
        community_rating FLOAT,
        genres_json TEXT,
        state VARCHAR(32),
        tmdb_id INTEGER,
        tvdb_id INTEGER,
        imdb_id VARCHAR(32),
        payload_json TEXT
    )
    """,
]


def test_migrate_runtime_schema_adds_new_columns_to_an_old_database(tmp_path, monkeypatch) -> None:
    engine = create_engine(f"sqlite:///{tmp_path / 'old-vanguarr.db'}")
    with engine.begin() as connection:
        for statement in OLD_SCHEMA_SQL:
            connection.exec_driver_sql(statement)
        connection.exec_driver_sql(
            "INSERT INTO llm_provider_configs (id, name, provider, model, priority, enabled) "
            "VALUES (1, 'Legacy', 'openai', 'gpt-old', 1, 1)"
        )
        connection.exec_driver_sql(
            "INSERT INTO task_runs (id, engine, status, summary) VALUES (1, 'decision_engine', 'success', 'Old run')"
        )
        connection.exec_driver_sql(
            "INSERT INTO library_media (id, source_provider, media_server_id, media_type, title, state) "
            "VALUES (1, 'jellyfin', 'item-1', 'movie', 'Arrival', 'available')"
        )

    monkeypatch.setattr(db_module, "engine", engine)
    db_module.init_db()
    db_module._migrate_runtime_schema()

    inspector = inspect(engine)
    assert {
        "max_output_tokens",
        "use_for_decision",
        "use_for_profile_enrichment",
    } <= {column["name"] for column in inspector.get_columns("llm_provider_configs")}
    assert {"progress_current", "progress_total", "current_label", "detail_json"} <= {
        column["name"] for column in inspector.get_columns("task_runs")
    }
    assert "content_fingerprint" in {column["name"] for column in inspector.get_columns("library_media")}

    with engine.connect() as connection:
        provider = connection.execute(
            text(
                "SELECT model, max_output_tokens, use_for_decision, use_for_profile_enrichment "
                "FROM llm_provider_configs WHERE id = 1"
            )
        ).one()
        task = connection.execute(
            text("SELECT summary, progress_current, progress_total, current_label, detail_json FROM task_runs WHERE id = 1")
        ).one()
        media = connection.execute(
            text("SELECT title, content_fingerprint FROM library_media WHERE id = 1")
        ).one()

    assert tuple(provider) == ("gpt-old", None, 1, 1)
    assert tuple(task) == ("Old run", None, None, "", "{}")
    assert tuple(media) == ("Arrival", "")
