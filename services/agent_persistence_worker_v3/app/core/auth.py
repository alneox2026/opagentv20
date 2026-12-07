"""Defense-in-depth authentication checks for Eventarc and internal worker routes."""

from __future__ import annotations

import asyncio
import logging

from fastapi import HTTPException, Request
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2 import id_token

from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.core.logging import log_structured

LOGGER = logging.getLogger(__name__)


def _extract_bearer_token(authorization_header: str | None) -> str | None:
    if not authorization_header:
        return None
    scheme, _, token = authorization_header.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise HTTPException(status_code=401, detail="Authorization must be a Bearer token.")
    return token.strip()


def _resolved_audiences(
    request: Request,
    configured_audience: str,
    *,
    include_request_path: bool = False,
) -> list[str]:
    path = request.url.path or ""
    if configured_audience:
        audiences = [configured_audience]
        base = configured_audience.rstrip("/")
        if include_request_path and path and path != "/" and not base.endswith(path):
            audiences.append(f"{base}{path}")
        return audiences
    host = str(request.headers.get("host") or "").strip()
    if host:
        base = f"https://{host}"
        audiences = [base]
        if include_request_path and path and path != "/":
            audiences.append(f"{base}{path}")
        return audiences
    return []


async def _verify_oidc_request(
    request: Request,
    *,
    allowed_emails: tuple[str, ...],
    missing_detail: str,
    invalid_detail: str,
    unexpected_account_detail: str,
    include_request_path: bool = False,
) -> None:
    settings = get_settings()
    if not settings.eventarc_auth_required:
        return

    token = _extract_bearer_token(request.headers.get("Authorization"))
    if not token:
        log_structured(
            LOGGER,
            logging.WARNING,
            "worker_oidc_missing_token",
            path=request.url.path,
        )
        raise HTTPException(status_code=401, detail=missing_detail)
    audiences = _resolved_audiences(
        request,
        settings.eventarc_audience,
        include_request_path=include_request_path,
    )
    if not audiences:
        raise HTTPException(status_code=500, detail="Worker OIDC audience could not be determined.")
    expected_audience: str | list[str] = audiences[0] if len(audiences) == 1 else audiences

    try:
        claims = await asyncio.to_thread(
            id_token.verify_oauth2_token,
            token,
            GoogleAuthRequest(),
            expected_audience,
        )
    except Exception as exc:
        log_structured(
            LOGGER,
            logging.WARNING,
            "worker_oidc_token_rejected",
            path=request.url.path,
            expected_audiences=audiences,
            error_type=type(exc).__name__,
        )
        raise HTTPException(status_code=401, detail=invalid_detail) from exc

    allowed = {email.strip() for email in allowed_emails if email and email.strip()}
    if allowed:
        token_email = str(claims.get("email", "")).strip()
        if token_email not in allowed:
            log_structured(
                LOGGER,
                logging.WARNING,
                "worker_oidc_unexpected_service_account",
                path=request.url.path,
                token_email=token_email,
            )
            raise HTTPException(status_code=403, detail=unexpected_account_detail)


async def verify_eventarc_request(request: Request) -> None:
    settings = get_settings()
    allowed = (
        (settings.eventarc_allowed_service_account,)
        if settings.eventarc_allowed_service_account
        else ()
    )
    await _verify_oidc_request(
        request,
        allowed_emails=allowed,
        missing_detail="Missing Eventarc bearer token.",
        invalid_detail="Invalid Eventarc bearer token.",
        unexpected_account_detail="Unexpected Eventarc service account.",
        include_request_path=True,
    )


async def verify_internal_request(request: Request) -> None:
    settings = get_settings()
    await _verify_oidc_request(
        request,
        allowed_emails=settings.internal_allowed_service_accounts,
        missing_detail="Missing internal service bearer token.",
        invalid_detail="Invalid internal service bearer token.",
        unexpected_account_detail="Unexpected internal caller service account.",
    )
