import hashlib
from datetime import datetime, timezone

from common.billing import customer_billing_period_document_id, customer_wallet_document_id
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.services.openai_cost_wallet_adjustment import (
    OpenAICostWalletAdjustmentService,
)


class Snapshot:
    def __init__(self, data):
        self.data = data
        self.exists = data is not None

    def to_dict(self):
        return dict(self.data) if self.data is not None else None


class Reference:
    def __init__(self, client, collection, document_id):
        self.client = client
        self.collection_name = collection
        self.document_id = document_id
        self.id = document_id
        self.key = (collection, document_id)

    def collection(self, name):
        return Collection(self.client, f"{self.collection_name}/{self.document_id}/{name}")

    def get(self):
        return Snapshot(self.client.documents.get(self.key))


class Collection:
    def __init__(self, client, name):
        self.client = client
        self.name = name

    def document(self, document_id):
        return Reference(self.client, self.name, document_id)


class Batch:
    def __init__(self, client):
        self.client = client
        self.ops = []

    def set(self, reference, data):
        self.ops.append((reference, data))

    def commit(self):
        for reference, data in self.ops:
            self.client.documents[reference.key] = dict(data)


class Transaction:
    def __init__(self, client):
        self.client = client

    def get(self, reference):
        return reference.get()

    def create(self, reference, data):
        if reference.key in self.client.documents:
            raise RuntimeError("document already exists")
        self.client.documents[reference.key] = dict(data)

    def update(self, reference, data):
        self.client.documents[reference.key].update(data)


class Firestore:
    def __init__(self):
        self.documents = {}

    def collection(self, name):
        return Collection(self, name)

    def transaction(self):
        return Transaction(self)

    def batch(self):
        return Batch(self)


def _run_transaction(client, operation):
    return operation(client.transaction())


def test_daily_provider_adjustment_is_idempotent_and_debt_aware(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION", "openai_cost_allocations_test")
    monkeypatch.setenv("FIRESTORE_CUSTOMER_WALLETS_COLLECTION", "wallets_test")
    monkeypatch.setenv("FIRESTORE_WALLET_TRANSACTIONS_COLLECTION", "wallet_transactions_test")
    monkeypatch.setenv("FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION", "periods_test")
    get_settings.cache_clear()
    settings = get_settings()
    client = Firestore()
    owner = "user-1"
    subject = "user-1"
    wallet_id = customer_wallet_document_id(subject)
    period_id = customer_billing_period_document_id(subject, "2026-11")
    client.documents[(settings.wallets_collection, wallet_id)] = {
        "owner_uid": owner,
        "billing_subject_id": subject,
        "status": "active",
        "available_credit_nanos": 10,
        "settled_usage_nanos": 100,
        "usage_debt_nanos": 0,
        "lifetime_usage_debt_added_nanos": 0,
    }
    client.documents[(settings.customer_billing_periods_collection, period_id)] = {
        "billing_subject_id": subject,
        "owner_uid": owner,
        "usage_estimated_nanos": 100,
        "collected_usage_nanos": 100,
        "uncollected_usage_nanos": 0,
    }
    service = OpenAICostWalletAdjustmentService(
        firestore_client_factory=lambda: client,
        transaction_runner=_run_transaction,
    )
    day = datetime(2026, 11, 10, tzinfo=timezone.utc)

    positive = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=130,
        provisional_assessed_cost_nanos=100,
    )
    duplicate = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=130,
        provisional_assessed_cost_nanos=100,
    )

    wallet = client.documents[(settings.wallets_collection, wallet_id)]
    assert positive.status == "adjusted"
    assert positive.charged_nanos == 10
    assert positive.debt_added_nanos == 20
    assert duplicate.status == "unchanged"
    assert wallet["available_credit_nanos"] == 0
    assert wallet["settled_usage_nanos"] == 110
    assert wallet["usage_debt_nanos"] == 20
    assert wallet["lifetime_usage_debt_added_nanos"] == 20

    downward = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=100,
        provisional_assessed_cost_nanos=100,
    )
    wallet = client.documents[(settings.wallets_collection, wallet_id)]
    assert downward.delta_nanos == -30
    assert downward.debt_reduced_nanos == 20
    assert downward.refunded_nanos == 10
    assert wallet["available_credit_nanos"] == 10
    assert wallet["settled_usage_nanos"] == 100
    assert wallet["usage_debt_nanos"] == 0

    below_estimate = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=90,
        provisional_assessed_cost_nanos=100,
    )
    wallet = client.documents[(settings.wallets_collection, wallet_id)]
    assert below_estimate.delta_nanos == -10
    assert below_estimate.refunded_nanos == 10
    assert wallet["available_credit_nanos"] == 20
    assert wallet["settled_usage_nanos"] == 90
    period = client.documents[(settings.customer_billing_periods_collection, period_id)]
    assert period["usage_estimated_nanos"] == 90
    assert period["collected_usage_nanos"] == 90
    get_settings.cache_clear()


def test_verified_components_merge_and_correct_cumulatively(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION", "openai_cost_allocations_components")
    monkeypatch.setenv("FIRESTORE_CUSTOMER_WALLETS_COLLECTION", "wallets_components")
    monkeypatch.setenv("FIRESTORE_WALLET_TRANSACTIONS_COLLECTION", "wallet_transactions_components")
    monkeypatch.setenv("FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION", "periods_components")
    get_settings.cache_clear()
    settings = get_settings()
    client = Firestore()
    owner = "user-components"
    subject = "customer-components"
    wallet_id = customer_wallet_document_id(subject)
    period_id = customer_billing_period_document_id(subject, "2026-11")
    client.documents[(settings.wallets_collection, wallet_id)] = {
        "owner_uid": owner,
        "billing_subject_id": subject,
        "status": "active",
        "available_credit_nanos": 1_000,
        "settled_usage_nanos": 0,
        "usage_debt_nanos": 0,
        "lifetime_usage_debt_added_nanos": 0,
    }
    client.documents[(settings.customer_billing_periods_collection, period_id)] = {
        "billing_subject_id": subject,
        "owner_uid": owner,
        "usage_estimated_nanos": 0,
        "collected_usage_nanos": 0,
        "uncollected_usage_nanos": 0,
    }
    service = OpenAICostWalletAdjustmentService(
        firestore_client_factory=lambda: client,
        transaction_runner=_run_transaction,
    )
    day = datetime(2026, 11, 10, tzinfo=timezone.utc)

    first = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=0,
        provisional_assessed_cost_nanos=0,
        component_settlements={
            "input_uncached_tokens|gpt-6-luna": {
                "provider_actual_cost_nanos": 80,
                "provisional_assessed_cost_nanos": 100,
            },
            "web_search_calls": {
                "provider_actual_cost_nanos": 20,
                "provisional_assessed_cost_nanos": 0,
            },
        },
    )
    second = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=0,
        provisional_assessed_cost_nanos=0,
        # The input category is unresolved on this pass, so only the verified
        # web-search value is submitted. The prior input value must be retained.
        component_settlements={
            "web_search_calls": {
                "provider_actual_cost_nanos": 30,
                "provisional_assessed_cost_nanos": 0,
            },
        },
    )
    third = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=0,
        provisional_assessed_cost_nanos=0,
        component_settlements={
            "input_uncached_tokens|gpt-6-luna": {
                "provider_actual_cost_nanos": 70,
                "provisional_assessed_cost_nanos": 100,
            },
        },
    )
    duplicate = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=0,
        provisional_assessed_cost_nanos=0,
        component_settlements={
            "input_uncached_tokens|gpt-6-luna": {
                "provider_actual_cost_nanos": 70,
                "provisional_assessed_cost_nanos": 100,
            },
        },
    )

    wallet = client.documents[(settings.wallets_collection, wallet_id)]
    state_documents = [
        value
        for (collection, _), value in client.documents.items()
        if collection == settings.openai_cost_allocations_collection
    ]
    adjustment_transactions = [
        value
        for (collection, _), value in client.documents.items()
        if collection == settings.wallet_transactions_collection
    ]
    assert first.status == "recorded"
    assert second.delta_nanos == 10
    assert third.delta_nanos == -10
    assert duplicate.status == "unchanged"
    assert wallet["available_credit_nanos"] == 1_000
    assert wallet["settled_usage_nanos"] == 0
    assert len(state_documents) == 1
    assert state_documents[0]["provider_actual_cost_nanos"] == 100
    assert state_documents[0]["provisional_assessed_cost_nanos"] == 100
    assert state_documents[0]["verified_components"]["web_search_calls"][
        "provider_actual_cost_nanos"
    ] == 30
    assert state_documents[0]["verified_components"]["input_uncached_tokens|gpt-6-luna"][
        "provider_actual_cost_nanos"
    ] == 70
    assert len(adjustment_transactions) == 2
    get_settings.cache_clear()


def test_component_migration_preserves_existing_flat_adjustment(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION", "openai_cost_allocations_migration")
    monkeypatch.setenv("FIRESTORE_CUSTOMER_WALLETS_COLLECTION", "wallets_migration")
    monkeypatch.setenv("FIRESTORE_WALLET_TRANSACTIONS_COLLECTION", "wallet_transactions_migration")
    monkeypatch.setenv("FIRESTORE_CUSTOMER_BILLING_PERIODS_COLLECTION", "periods_migration")
    get_settings.cache_clear()
    settings = get_settings()
    client = Firestore()
    owner = "user-migration"
    subject = "customer-migration"
    wallet_id = customer_wallet_document_id(subject)
    period_id = customer_billing_period_document_id(subject, "2026-11")
    client.documents[(settings.wallets_collection, wallet_id)] = {
        "owner_uid": owner,
        "billing_subject_id": subject,
        "status": "active",
        "available_credit_nanos": 970,
        "settled_usage_nanos": 30,
        "usage_debt_nanos": 0,
        "lifetime_usage_debt_added_nanos": 0,
    }
    client.documents[(settings.customer_billing_periods_collection, period_id)] = {
        "billing_subject_id": subject,
        "owner_uid": owner,
        "usage_estimated_nanos": 30,
        "collected_usage_nanos": 30,
        "uncollected_usage_nanos": 0,
    }
    service = OpenAICostWalletAdjustmentService(
        firestore_client_factory=lambda: client,
        transaction_runner=_run_transaction,
    )
    day = datetime(2026, 11, 10, tzinfo=timezone.utc)
    state_id = hashlib.sha256(
        f"proj_test:2026-11-10:{subject}".encode("utf-8")
    ).hexdigest()
    client.documents[(settings.openai_cost_allocations_collection, state_id)] = {
        "allocation_state_id": state_id,
        "billing_subject_id": subject,
        "owner_uid": owner,
        "provider": "openai",
        "project_id": "proj_test",
        "cost_day": day,
        "policy_version": "openai-provider-cost-allocation-v8",
        "provider_actual_cost_nanos": 130,
        "provisional_assessed_cost_nanos": 100,
        "applied_adjustment_nanos": 30,
        "revision": 1,
    }
    first = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=0,
        provisional_assessed_cost_nanos=0,
        component_settlements={
            "web_search_calls": {
                "provider_actual_cost_nanos": 40,
                "provisional_assessed_cost_nanos": 0,
            },
        },
    )
    second = service.apply_sync(
        billing_subject_id=subject,
        owner_uid=owner,
        project_id="proj_test",
        day_start=day,
        provider_actual_cost_nanos=0,
        provisional_assessed_cost_nanos=0,
        component_settlements={
            "web_search_calls": {
                "provider_actual_cost_nanos": 50,
                "provisional_assessed_cost_nanos": 0,
            },
        },
    )

    wallet = client.documents[(settings.wallets_collection, wallet_id)]
    state = client.documents[(settings.openai_cost_allocations_collection, state_id)]
    assert first.delta_nanos == 0
    assert state["legacy_adjustment_offset_nanos"] == -10
    assert second.delta_nanos == 10
    assert wallet["available_credit_nanos"] == 960
    assert wallet["settled_usage_nanos"] == 40
    get_settings.cache_clear()


def test_prepare_component_settlements_reports_specific_container_evidence_errors(monkeypatch):
    import pytest
    from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError

    get_settings.cache_clear()
    monkeypatch.setenv("FIRESTORE_OPENAI_COST_ALLOCATIONS_COLLECTION", "openai_cost_allocations_evidence")
    get_settings.cache_clear()
    client = Firestore()
    service = OpenAICostWalletAdjustmentService(
        firestore_client_factory=lambda: client,
        transaction_runner=_run_transaction,
    )
    day = datetime(2026, 11, 29, tzinfo=timezone.utc)

    base_session = {
        "session_id": "sess-1",
        "billing_subject_id": "customer-1",
        "owner_uid": "uid-1",
        "environment_type": "openai_hosted",
        "container_size": "small",
        "session_created_at": datetime(2026, 11, 29, 10, 0, tzinfo=timezone.utc),
        "active_day": "2026-11-29",
        "activity_basis": ["session_created_in_cost_day", "turn_in_cost_day"],
        "duration_weight_ms": 5000,
        "duration_weight_total_ms": 5000,
        "duration_weight_complete": True,
        "duration_weight_source": "openai_turn_started_at_completed_at",
        "duration_weight_resolution_ms": 1000,
        "ledger_turn_count": 2,
        "reported_root_turn_count": 2,
        "missing_turn_count": 0,
        "session_allocated_cost_nanos": 1000,
    }

    def run_with_session(session_override: dict[str, object]):
        return service.prepare_component_settlements(
            billing_subject_id="customer-1",
            owner_uid="uid-1",
            project_id="proj_test",
            day_start=day,
            component_settlements={
                "hosted_container_sessions|small": {
                    "provider_actual_cost_nanos": 1000,
                    "provisional_assessed_cost_nanos": 0,
                    "allocation_evidence": [
                        {
                            "weight_kind": "hosted_container_sessions",
                            "component_key": "hosted_container_sessions|small",
                            "container_size": "small",
                            "customer_weight": 5000,
                            "customer_weight_total": 5000,
                            "allocated_cost_nanos": 1000,
                            "weight_unit": "milliseconds",
                            "session_duration_weight_evidence": [session_override],
                        }
                    ],
                }
            },
        )

    assert "hosted_container_sessions|small" in run_with_session(dict(base_session))

    cases = [
        ({**base_session, "container_size": "medium"}, "billed customer, day, or size"),
        ({**base_session, "session_created_at": "2026-11-29T10:00:00Z"}, "UTC session_created_at timestamp"),
        ({**base_session, "activity_basis": ["openai_session_created_at"]}, "activity_basis"),
        ({**base_session, "duration_weight_complete": False}, "duration weight metadata"),
        ({**base_session, "ledger_turn_count": 0}, "turn counts"),
        ({**base_session, "duration_weight_total_ms": 4000}, "duration_weight_total_ms"),
    ]
    for mutated, expected_text in cases:
        with pytest.raises(RetryableWorkerError, match=expected_text):
            run_with_session(mutated)
    get_settings.cache_clear()
