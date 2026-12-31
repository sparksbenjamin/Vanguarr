import asyncio
from types import SimpleNamespace

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.core.db import Base
from app.core.models import RequestOutcomeEvent, RequestedMedia, SeerWebhookEvent
from app.core.services import VanguarrService
from app.core.settings import Settings


def _service(tmp_path) -> tuple[VanguarrService, sessionmaker]:
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    session_factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
    Base.metadata.create_all(bind=engine)

    class FakeMediaServer:
        async def list_users(self) -> list[dict[str, str]]:
            return [{"Id": "user-1", "Name": "alice"}]

    settings = Settings(
        data_dir=tmp_path / "data",
        profiles_dir=tmp_path / "profiles",
        logs_dir=tmp_path / "logs",
        log_file=tmp_path / "logs" / "vanguarr.log",
        suggestions_enabled=False,
    )
    service = VanguarrService(
        settings=settings,
        media_server=FakeMediaServer(),
        seer=SimpleNamespace(),
        tmdb=SimpleNamespace(enabled=False),
        llm=SimpleNamespace(),
        session_factory=session_factory,
    )
    service.profile_store.write_payload(
        "alice",
        {
            "username": "alice",
            "profile_state": "ready",
            "history_count": 1,
            "summary_block": "summary",
        },
    )
    with session_factory() as session:
        session.add(
            RequestedMedia(
                id=7,
                username="alice",
                media_type="movie",
                media_id=550,
                media_title="Arrival",
                source="recommended:Seed",
                seer_request_id=42,
            )
        )
        session.commit()
    return service, session_factory


def test_webhook_outcome_mapping_covers_notification_types() -> None:
    cases = [
        ("MEDIA_PENDING", "", None, None),
        ("MEDIA_APPROVED", "", None, "approved"),
        ("MEDIA_DECLINED", "", None, "denied"),
        ("", "MEDIA_DENIED", None, "denied"),
        ("MEDIA_FAILED", "", None, "unavailable"),
        ("MEDIA_AVAILABLE", "", "AVAILABLE", "downloaded"),
        ("", "MEDIA_IMPORT", "PARTIALLY_AVAILABLE", "downloaded"),
    ]
    for notification_type, event_name, media_status, expected in cases:
        assert (
            VanguarrService._request_outcome_from_webhook(
                notification_type=notification_type,
                event_name=event_name,
                media_status=media_status,
            )
            == expected
        )


def test_ingest_seer_webhook_records_outcome_once_and_dedupes_redelivery(tmp_path) -> None:
    service, session_factory = _service(tmp_path)
    payload = {
        "notification_type": "MEDIA_APPROVED",
        "request_id": 42,
        "requested_by": "alice",
        "media_type": "movie",
        "media_tmdbid": 550,
        "media_status": "APPROVED",
        "subject": "Arrival",
    }

    first = asyncio.run(service.ingest_seer_webhook(payload))
    second = asyncio.run(service.ingest_seer_webhook(dict(payload)))

    assert first["status"] == "accepted"
    assert first["recorded_outcome"] == "approved"
    assert first["refreshed_suggestions"] is False
    assert second["status"] == "duplicate"
    assert second["delivery_key"] == first["delivery_key"]
    assert "recorded_outcome" not in second

    with session_factory() as session:
        events = list(session.scalars(select(SeerWebhookEvent)))
        outcomes = list(session.scalars(select(RequestOutcomeEvent)))
        requested = session.get(RequestedMedia, 7)

    assert len(events) == 1
    assert events[0].request_id == 42
    assert len(outcomes) == 1
    assert outcomes[0].username == "alice"
    assert outcomes[0].requested_media_id == 7
    assert outcomes[0].outcome == "approved"
    assert outcomes[0].request_id == requested.seer_request_id
