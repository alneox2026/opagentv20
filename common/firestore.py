"""Firestore helper utilities."""

from __future__ import annotations

from datetime import datetime
from typing import Any


def where_field_filter(query: Any, field_path: str, op_string: str, value: Any) -> Any:
    """Apply a Firestore filter using keyword FieldFilter when supported."""
    try:
        from google.cloud.firestore_v1.base_query import FieldFilter
    except (ImportError, ModuleNotFoundError):
        return query.where(field_path, op_string, value)
    try:
        return query.where(filter=FieldFilter(field_path, op_string, value))
    except TypeError:
        return query.where(field_path, op_string, value)


def stream_date_range(collection: Any, field: str, start: datetime, end: datetime):
    """Stream bounded [start, end) range query results using FieldFilter when supported."""
    query = where_field_filter(collection, field, ">=", start)
    query = where_field_filter(query, field, "<", end)
    return query.stream()


def get_transaction_document_snapshot(transaction: Any, document_ref: Any) -> Any:
    """Read one document within a Firestore transaction safely across SDK versions.

    ``google-cloud-firestore`` returns an iterator/generator from ``Transaction.get``
    when passed a document reference in modern SDK versions. Keep that SDK
    detail encapsulated here while continuing to support the direct snapshot
    shape used by mocks and unit tests.
    """
    result = transaction.get(document_ref)
    if hasattr(result, "exists") and callable(getattr(result, "to_dict", None)):
        return result

    try:
        snapshot = next(iter(result))
    except StopIteration as exc:
        raise RuntimeError("Firestore transaction read returned no document snapshot.") from exc

    if not hasattr(snapshot, "exists") or not callable(getattr(snapshot, "to_dict", None)):
        raise RuntimeError("Firestore transaction read returned an invalid document snapshot.")
    return snapshot
