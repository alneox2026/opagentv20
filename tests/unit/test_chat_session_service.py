import asyncio

import pytest

from common.openai_usage_metadata import get_pricing_snapshot
from common.schemas import AgentConfig, ChatRequest
from services.agent_gateway_v3.app.core.errors import ApiError
from services.agent_gateway_v3.app.services.chat_session_service import ChatSessionService


def _agent_config() -> AgentConfig:
    return AgentConfig(
        agent_id="maxima",
        backend="openai_managed",
        remote_agent_id="agent_test123",
        model="gpt-6-luna",
    )


class FakeThreadRepository:
    def __init__(self, thread):
        self.thread = thread
        self.calls = []

    def assert_active_owned_thread(self, client, *, thread_id, user_id, agent_id):
        self.calls.append(
            {
                "thread_id": thread_id,
                "user_id": user_id,
                "agent_id": agent_id,
            }
        )
        return self.thread


def test_existing_thread_uses_backend_owned_session_id() -> None:
    pricing = get_pricing_snapshot("gpt-6-luna")
    repository = FakeThreadRepository(
        {
            "session_id": "stored-session",
            "openai_model": pricing["model"],
            "openai_pricing_version": pricing["pricing_version"],
            "openai_pricing_config_version": 1,
            "openai_pricing_snapshot": pricing,
        }
    )
    service = ChatSessionService(
        thread_repository=repository,
        firestore_client_factory=lambda: object(),
    )

    result = asyncio.run(
        service.resolve_existing(
            agent_config=_agent_config(),
            user_id="user-1",
            request=ChatRequest(message="hello", thread_id="thread-1"),
        )
    )

    assert result.thread_id == "thread-1"
    assert result.session_id == "stored-session"
    assert result.created_new is False
    assert repository.calls == [
        {"thread_id": "thread-1", "user_id": "user-1", "agent_id": "maxima"}
    ]


def test_existing_thread_rejects_client_session_mismatch() -> None:
    service = ChatSessionService(
        thread_repository=FakeThreadRepository({"session_id": "stored-session"}),
        firestore_client_factory=lambda: object(),
    )

    with pytest.raises(ApiError) as exc_info:
        asyncio.run(
            service.resolve_existing(
                agent_config=_agent_config(),
                user_id="user-1",
                request=ChatRequest(
                    message="hello",
                    thread_id="thread-1",
                    session_id="wrong-session",
                ),
            )
        )

    assert exc_info.value.code == "session_id_mismatch"


def test_new_thread_rejects_orphan_client_session_id() -> None:
    service = ChatSessionService(
        thread_repository=FakeThreadRepository({"session_id": "stored-session"}),
        firestore_client_factory=lambda: object(),
    )

    with pytest.raises(ApiError) as exc_info:
        asyncio.run(
            service.resolve_existing(
                agent_config=_agent_config(),
                user_id="user-1",
                request=ChatRequest(message="hello", session_id="client-session"),
            )
        )

    assert exc_info.value.code == "session_id_without_thread_id"


def test_create_new_with_defer_persistence_returns_thread_writes() -> None:
    from datetime import datetime, timezone
    from types import SimpleNamespace

    pricing = get_pricing_snapshot("gpt-6-luna")
    writes_built: list[dict] = []

    class TrackingRepo:
        def build_created_openai_session_writes(self, **kwargs):
            writes_built.append(kwargs)
            return {
                "thread_id": kwargs["thread_id"],
                "thread_payload": {"uid": kwargs["user_id"], "session_id": kwargs["session_id"]},
                "outbox_doc_id": None,
                "outbox_payload": None,
            }

        def record_created_openai_session(self, *_args, **_kwargs):
            raise AssertionError("Should not persist eagerly when defer_persistence=True")

    class FakeRuntime:
        async def ensure_session(self, **_kwargs):
            return SimpleNamespace(
                session_id="sess-new",
                thread_id="thr-new",
                environment_type="openai_hosted",
                container_size="medium",
                environment_id="env-1",
                created_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
                container_size_reported=True,
            )

    service = ChatSessionService(
        thread_repository=TrackingRepo(),
        firestore_client_factory=lambda: (_ for _ in ()).throw(AssertionError("No Firestore client needed")),
    )
    resolved = asyncio.run(
        service.create_new(
            runtime_client=FakeRuntime(),
            agent_config=_agent_config(),
            user_id="user-1",
            request=ChatRequest(message="hello"),
            defer_persistence=True,
        )
    )
    assert resolved.created_new is True
    assert resolved.model == pricing["model"]
    assert resolved.deferred_thread_writes is not None
    assert resolved.deferred_thread_writes["thread_id"] == "thr-new"
    assert len(writes_built) == 1
