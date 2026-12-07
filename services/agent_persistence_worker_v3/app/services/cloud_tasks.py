"""Lightweight Cloud Tasks REST v2 dispatcher for asynchronous worker fan-out."""

from __future__ import annotations

import base64
import json
import re
from typing import Any, Callable

import httpx

from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError

_CLOUD_TASKS_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
_CLOUD_TASKS_BASE_URL = "https://cloudtasks.googleapis.com/v2"
_TASK_ID_INVALID_RE = re.compile(r"[^A-Za-z0-9_-]+")


def sanitize_task_id(raw_id: str) -> str:
    """Normalize an identifier to a valid Cloud Tasks task ID."""
    cleaned = _TASK_ID_INVALID_RE.sub("-", raw_id).strip("-")
    if not cleaned:
        return "task"
    return cleaned[:480]


def _default_access_token() -> str:
    import google.auth
    from google.auth.transport.requests import Request as GoogleAuthRequest

    credentials, _ = google.auth.default(scopes=[_CLOUD_TASKS_SCOPE])
    if not credentials.valid:
        credentials.refresh(GoogleAuthRequest())
    if not credentials.token:
        raise RetryableWorkerError("Unable to obtain GCP access token for Cloud Tasks.")
    return str(credentials.token)


class CloudTasksDispatcher:
    """Dispatches internal HTTP tasks to Cloud Run via the Cloud Tasks v2 REST API."""

    def __init__(
        self,
        *,
        project_id: str,
        location: str,
        queue_name: str,
        service_account_email: str = "",
        audience: str = "",
        token_provider: Callable[[], str] | None = None,
        http_client_factory: Callable[[], httpx.Client] | None = None,
    ) -> None:
        self._project_id = project_id.strip()
        self._location = location.strip()
        self._queue_name = queue_name.strip()
        self._service_account_email = service_account_email.strip()
        self._audience = audience.strip()
        self._token_provider = token_provider or _default_access_token
        self._http_client_factory = http_client_factory or (
            lambda: httpx.Client(timeout=15.0)
        )

    @property
    def enabled(self) -> bool:
        return bool(self._project_id and self._location and self._queue_name)

    def _queue_path(self) -> str:
        return (
            f"projects/{self._project_id}/locations/{self._location}/queues/{self._queue_name}"
        )

    def create_http_task(
        self,
        *,
        target_url: str,
        payload: dict[str, Any],
        task_id: str | None = None,
        audience: str | None = None,
    ) -> dict[str, Any]:
        """Enqueue a JSON POST HTTP task, treating duplicate named tasks as idempotent."""
        if not self.enabled:
            raise RetryableWorkerError("Cloud Tasks queue is not configured.")
        queue_path = self._queue_path()
        encoded_body = base64.b64encode(
            json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        ).decode("ascii")
        http_request: dict[str, Any] = {
            "httpMethod": "POST",
            "url": target_url,
            "headers": {"Content-Type": "application/json"},
            "body": encoded_body,
        }
        if self._service_account_email:
            http_request["oidcToken"] = {
                "serviceAccountEmail": self._service_account_email,
                "audience": (audience or self._audience or target_url).strip(),
            }
        task: dict[str, Any] = {"httpRequest": http_request}
        if task_id:
            task["name"] = f"{queue_path}/tasks/{sanitize_task_id(task_id)}"

        access_token = self._token_provider()
        url = f"{_CLOUD_TASKS_BASE_URL}/{queue_path}/tasks"
        try:
            with self._http_client_factory() as client:
                response = client.post(
                    url,
                    headers={
                        "Authorization": f"Bearer {access_token}",
                        "Content-Type": "application/json",
                    },
                    json={"task": task},
                )
        except Exception as exc:
            raise RetryableWorkerError(
                f"Failed calling Cloud Tasks create task API: {exc}"
            ) from exc

        if response.status_code == 409 and task_id:
            return {
                "name": task["name"],
                "already_exists": True,
            }
        if response.status_code >= 400:
            raise RetryableWorkerError(
                f"Cloud Tasks create task API returned HTTP {response.status_code}: {response.text[:300]}"
            )
        try:
            data = response.json()
        except ValueError:
            data = {}
        return data if isinstance(data, dict) else {}
