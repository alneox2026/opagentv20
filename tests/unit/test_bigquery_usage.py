from datetime import date, datetime, timezone
import json

from services.agent_persistence_worker_v3.app.services.bigquery_usage import (
    BigQueryCostAllocationService,
    BigQueryUsageAggregationService,
    _allocation_sql,
    _format_bigquery_numeric,
    usage_fact_from_ledger,
)
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
    _bigquery_allocation_report,
    _shadow_totals_match,
    _shadow_usage_totals,
)


def test_usage_fact_is_compact_and_preserves_server_billing_identity():
    fact = usage_fact_from_ledger(
        {
            "turn_id": "turn-1",
            "billing_subject_id": "customer-1",
            "uid": "uid-1",
            "session_id": "session-1",
            "created_at": datetime(2026, 11, 23, 23, 30, tzinfo=timezone.utc),
            "pricing_model": "gpt-6-luna",
            "pricing_version": "rates-7",
            "estimated_cost_usd_nanos": 12345,
            "billable_tokens": {
                "input_uncached": 10,
                "input_cached": 20,
                "input_cache_write": 30,
                "output_including_reasoning": 40,
            },
            "usage": {
                "estimated_cost_complete": True,
                "provider_resource_usage": {
                    "attribution_complete": True,
                    "web_search_calls": 2,
                    "openai_root_agent_turn_duration_ms": 1200,
                    "openai_root_agent_turn_count": 1,
                    "openai_root_agent_turn_duration_complete": True,
                },
            },
            "openai_environment_type": "openai_hosted",
            "openai_container_size": "medium",
        },
        project_id="proj_test123",
        revision=3,
        recorded_at=datetime(2026, 11, 24, 1, 0, tzinfo=timezone.utc),
    )

    assert fact["usage_day"] == "2026-11-23"
    assert fact["billing_subject_id"] == "customer-1"
    assert fact["owner_uid"] == "uid-1"
    assert fact["revision"] == 3
    assert fact["input_cache_write_tokens"] == 30
    assert fact["web_search_calls"] == 2
    assert fact["root_turn_duration_ms"] == 1200
    assert fact["environment_type"] == "openai_hosted"
    assert fact["token_usage_complete"] is True
    assert "prompt" not in fact and "response" not in fact


def test_shadow_aggregate_parity_compares_all_cost_relevant_totals():
    users = {
        "customer-1": {
            "ledger_turn_count": 2,
            "ledger_session_ids": {"session-1"},
            "web_search_calls": 3,
            "models": {
                "gpt-6-luna": {
                    "estimated_cost_nanos": 123,
                    "input_uncached_tokens": 10,
                    "input_cached_tokens": 20,
                    "input_cache_write_tokens": 30,
                    "output_tokens": 40,
                }
            },
        }
    }
    local = _shadow_usage_totals(users)
    assert local == {
        "customer_count": 1,
        "turn_count": 2,
        "local_estimate_nanos": 123,
        "input_uncached_tokens": 10,
        "input_cached_tokens": 20,
        "input_cache_write_tokens": 30,
        "output_tokens": 40,
        "web_search_calls": 3,
        "session_count": 1,
    }
    assert _shadow_totals_match(local, local) is True
    assert _shadow_totals_match(local, {**local, "web_search_calls": 4}) is False


def test_bigquery_allocation_sql_uses_exact_checks_and_duration_proxy():
    sql = _allocation_sql(
        project="project_test",
        dataset="usage_test",
        openai_project="proj_test123",
    )

    assert "FROM `project_test.usage_test.daily_customer_usage`" in sql
    assert "FROM `project_test.usage_test.daily_session_usage`" in sql
    assert "provider_token_quantity_mismatch" in sql
    assert "web_search_quantity_mismatch" in sql
    assert "@container_source_complete IS NOT TRUE" in sql
    assert "duration_weight_ms" in sql
    assert "duration_weighted_provider_root_agent_turn_time_proxy" in sql
    assert "FALSE AS weight_is_container_runtime" in sql


def test_authoritative_bigquery_allocator_streams_customer_targets(monkeypatch, request):
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("BIGQUERY_USAGE_LOCATION", "US")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    summary = {"status": "partial_review", "allocated_cost_nanos": 7}
    first_row = {
        "summary_json": json.dumps(summary),
        "billing_subject_id": "customer-a",
        "owner_uid": "uid-a",
        "component_targets_json": json.dumps(
            [
                {
                    "component_key": "hosted_container_sessions|medium",
                    "provider_actual_cost_nanos": 7,
                    "provisional_assessed_cost_nanos": 0,
                    "allocation_evidence_json": json.dumps(
                        [
                            {
                                "allocation_basis": "provider_root_agent_turn_elapsed_ms_by_session",
                                "session_duration_weight_evidence_json": json.dumps(
                                    [
                                        {
                                            "session_id": "session-a",
                                            "billing_subject_id": "customer-a",
                                            "owner_uid": "uid-a",
                                            "environment_type": "openai_hosted",
                                            "container_size": "medium",
                                            "active_day": "2026-11-23",
                                            "duration_weight_ms": 2500,
                                            "duration_weight_complete": True,
                                            "duration_weight_source": "openai_turn_started_at_completed_at",
                                            "weight_is_container_runtime": False,
                                            "session_allocated_cost_nanos": 7,
                                        }
                                    ]
                                ),
                            }
                        ]
                    ),
                }
            ]
        ),
    }
    second_row = {
        "summary_json": None,
        "billing_subject_id": "customer-b",
        "owner_uid": "uid-b",
        "component_targets_json": json.dumps(
            [
                {
                    "component_key": "web_search_calls",
                    "provider_actual_cost_nanos": 3,
                    "provisional_assessed_cost_nanos": 0,
                    "allocation_evidence_json": "[]",
                }
            ]
        ),
    }

    class FakeJob:
        job_id = "job-1"

        def result(self, page_size):
            assert page_size == 1000
            return iter([first_row, second_row])

    class FakeClient:
        def query(self, sql, *, job_config, location):
            self.sql = sql
            self.job_config = job_config
            self.location = location
            return FakeJob()

    client = FakeClient()
    allocator = BigQueryCostAllocationService(bigquery_client_factory=lambda: client)
    summary_result, customer_rows = allocator.allocate_day(
        usage_day=datetime(2026, 11, 23, tzinfo=timezone.utc).date(),
        provider_rows=[
            {
                "line_item": "container usage, 4gb",
                "api_source": "agents_api",
                "amount_usd": "0.00000007",
                "provider_quantity": "0.5832",
                "provider_quantity_unit": "duration_minutes",
                "semantic_quantity_unit": None,
                "semantic_quantity_unit_source": None,
            }
        ],
        source_summary={"missing_session_id_turn_count": 0, "unattributed_turn_count": 0},
    )

    rows = list(customer_rows)
    assert summary_result == summary
    assert rows[0][0:2] == ("customer-a", {"owner_uid": "uid-a"})
    evidence = rows[0][2]["hosted_container_sessions|medium"]["allocation_evidence"][0]
    assert evidence["session_duration_weight_evidence"][0]["duration_weight_ms"] == 2500
    assert evidence["session_duration_weight_evidence"][0]["weight_is_container_runtime"] is False
    assert rows[1][0] == "customer-b"
    assert client.location == "US"
    parameters = {parameter.name: parameter.value for parameter in client.job_config.query_parameters}
    provider_rows = json.loads(parameters["provider_rows_json"])
    assert provider_rows[0]["provider_quantity"] == "0.5832"
    assert provider_rows[0]["provider_quantity_unit"] == "duration_minutes"
    assert parameters["container_source_complete"] is True


def test_bigquery_web_search_report_does_not_mark_unallocated_non_agent_row_verified():
    components, line_items, web_search, container = _bigquery_allocation_report(
        {
            "component_statuses_json": "[]",
            "line_item_evidence_json": json.dumps(
                [
                    {
                        "row_index": 0,
                        "line_item": "web search tool calls",
                        "api_source": "other_source",
                        "weight_kind": "web_search_calls",
                        "allocation_status": "unallocated",
                        "allocation_reason": "non_agents_api_cost_source",
                        "provider_amount_nanos": 20,
                        "provider_call_count": None,
                        "provider_quantity": "2",
                        "provider_quantity_unit": "tokens",
                    }
                ]
            ),
            "local_web_search_calls": 0,
            "web_search_counts_match": True,
            "hosted_session_count": 0,
            "hosted_duration_complete_count": 0,
            "hosted_duration_weight_total_ms": 0,
        },
        datetime(2026, 11, 23, tzinfo=timezone.utc).date(),
    )

    assert components == {}
    assert line_items[0]["provider_quantity_unit"] == "tokens"
    assert web_search["status"] == "manual_review"
    assert container["weight_is_container_runtime"] is False


def test_bigquery_sql_fixes_and_numeric_formatting(monkeypatch, request) -> None:
    from decimal import Decimal

    assert _format_bigquery_numeric(Decimal("0.000000001")) == "0.000000001"
    assert _format_bigquery_numeric("1E-7") == "0.0000001"
    assert _format_bigquery_numeric("12.34500") == "12.345"
    assert _format_bigquery_numeric("NaN") is None
    assert _format_bigquery_numeric(None) is None

    sql = _allocation_sql(
        project="project_test",
        dataset="usage_test",
        openai_project="proj_test123",
    )
    assert "STARTS_WITH(c.component_key, 'cache_write_proxy_tokens|')" in sql
    assert "p.component_key IS NULL AND l.component_key IS NOT NULL" in sql
    assert "IF(r.weight_kind = 'hosted_container_sessions', 'duration_weighted_provider_root_agent_turn_time_proxy', NULL) AS allocation_policy" in sql
    assert "CREATE TEMP TABLE session_turn_evidence AS" in sql
    assert "CREATE TEMP TABLE session_activity_evidence AS" in sql
    assert "PARTITION BY project_id, usage_day, session_id, activity_basis" in sql
    assert "WHEN 'openai_session_created_at' THEN 'session_created_in_cost_day'" in sql
    assert "WHEN 'last_message_at' THEN 'thread_last_message_in_cost_day'" in sql
    assert "'turn_in_cost_day' AS mapped_basis" in sql
    assert "weight_total AS duration_weight_total_ms" in sql
    assert "row_index AS provider_row_index" in sql
    assert "ledger_turn_count AS ledger_turn_count" in sql
    assert "reported_root_turn_count AS reported_root_turn_count" in sql
    assert "missing_turn_count AS missing_turn_count" in sql
    assert "OR ARRAY_LENGTH(activity_basis) = 0" in sql
    assert "OR ledger_turn_count != turn_count" in sql

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("BIGQUERY_USAGE_LOCATION", "US")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    executed_queries: list[str] = []

    class FakeQueryJob:
        def __init__(self, rows):
            self._rows = rows

        def result(self):
            return self._rows

    class FakeBQClient:
        def query(self, query_sql, job_config=None, location=None):
            del job_config, location
            executed_queries.append(query_sql)
            return FakeQueryJob(
                [
                    {
                        "customer_count": 1,
                        "ledger_turn_count": 1,
                        "reservation_turn_count": 1,
                        "orphan_reservation_count": 0,
                    }
                ]
            )

    summary = BigQueryUsageAggregationService(
        bigquery_client_factory=lambda: FakeBQClient()
    ).refresh_day(date(2026, 11, 23))

    assert summary["customer_count"] == 1
    assert len(executed_queries) == 1
    refresh_sql = executed_queries[0]
    assert "CAST(NULL AS BOOL) AS duration_attribution_complete" in refresh_sql
    assert "NOT COALESCE(duration_attribution_complete, FALSE)" in refresh_sql
    assert "PARTITION BY project_id, usage_day, session_id, activity_basis" in refresh_sql
    assert "DATE_SUB(@usage_day, INTERVAL 1 DAY) AND DATE_ADD(@usage_day, INTERVAL 1 DAY)" in refresh_sql
    assert "r.usage_day = @usage_day" in refresh_sql
    assert "LOGICAL_AND(COALESCE(j.token_usage_complete, FALSE))" in refresh_sql
    assert "AND COALESCE(j.estimated_cost_complete, FALSE)" not in refresh_sql


def test_allocation_sql_avoids_same_select_alias_and_supports_cache_write_conservation():
    sql = _allocation_sql(
        project="project_test",
        dataset="usage_test",
        openai_project="proj_test123",
    )

    row_weights_stmt = sql.split("CREATE TEMP TABLE row_weights AS", 1)[1].split(
        "CREATE TEMP TABLE allocation_units AS", 1
    )[0]
    assert "WITH customer_model_totals AS (" in row_weights_stmt
    assert "provider_model_totals AS (" in row_weights_stmt
    assert "container_size_totals AS (" in row_weights_stmt
    assert "LEFT JOIN customer_model_totals AS cmt ON cmt.model = r.matched_model" in row_weights_stmt
    assert "LEFT JOIN provider_model_totals AS pmt ON pmt.model = r.matched_model" in row_weights_stmt
    assert "(SELECT " not in row_weights_stmt
    assert "FROM computed AS r;" in row_weights_stmt
    outer_select = row_weights_stmt.split("FROM mapped_rows AS r", 1)[1]
    assert "r.expected_weight_total" in outer_select
    assert "WHEN r.weight_kind IN ('input_uncached_tokens','input_cached_tokens','output_tokens','cache_write_proxy_tokens') AND r.provider_token_count IS NULL THEN 'provider_token_quantity_invalid'" in outer_select
    assert "WHEN r.weight_kind = 'cache_write_proxy_tokens'" in outer_select
    assert "r.provider_cache_write_model_total = r.customer_cache_write_total" in outer_select
    assert "r.customer_cache_write_total > 0 OR r.provider_cache_write_row_count = 0" in outer_select
    assert "r.customer_cache_write_total = 0" in outer_select
    assert "(r.provider_uncached_model_total + r.provider_cache_write_model_total) = r.customer_uncached_total" in outer_select

    line_item_summary_and_tail = sql.split("CREATE TEMP TABLE row_allocation_totals AS", 1)[1]
    assert "LEFT JOIN row_allocation_totals AS rat USING (row_index)" in line_item_summary_and_tail
    assert "l.allocated_cost_nanos" in line_item_summary_and_tail
    assert "WHERE a.row_index =" not in line_item_summary_and_tail


def test_usage_fact_uses_token_reporting_completeness_not_estimated_cost_complete(monkeypatch) -> None:
    from common.openai_usage_metadata import aggregate_turn_usage

    monkeypatch.setenv("DEPLOYMENT_ENVIRONMENT", "test")
    normalized_usage = aggregate_turn_usage(
        [
            {
                "input_tokens": 154779,
                "output_tokens": 1048,
                "input_tokens_details": {"cached_tokens": 111643},
            }
        ],
        model_name="gpt-6-luna",
        completed_turn_count=1,
        missing_usage_turn_count=0,
    )
    assert normalized_usage["estimated_cost_complete"] is False
    assert normalized_usage["usage_reporting_complete"] is True

    fact = usage_fact_from_ledger(
        {
            "turn_id": "turn-real",
            "billing_subject_id": "customer-1",
            "uid": "uid-1",
            "session_id": "session-1",
            "created_at": datetime(2026, 11, 28, 14, 16, tzinfo=timezone.utc),
            "pricing_model": "gpt-6-luna",
            "pricing_version": normalized_usage["pricing_version"],
            "estimated_cost_usd_nanos": 5954030,
            "billable_tokens": normalized_usage["billable_tokens"],
            "usage": normalized_usage,
        },
        project_id="proj_test123",
        revision=1,
        recorded_at=datetime(2026, 11, 28, 14, 20, tzinfo=timezone.utc),
    )
    assert fact["estimated_cost_complete"] is False
    assert fact["token_usage_complete"] is True

    pending_fact = usage_fact_from_ledger(
        {
            "turn_id": "turn-pending",
            "billing_subject_id": "customer-1",
            "uid": "uid-1",
            "session_id": "session-1",
            "created_at": datetime(2026, 11, 28, 14, 16, tzinfo=timezone.utc),
            "pricing_model": "gpt-6-luna",
            "billable_tokens": normalized_usage["billable_tokens"],
            "usage": {
                **normalized_usage,
                "usage_reporting_complete": False,
                "billing_status": "pending_provider_usage",
            },
        },
        project_id="proj_test123",
        revision=1,
        recorded_at=datetime(2026, 11, 28, 14, 20, tzinfo=timezone.utc),
    )
    assert pending_fact["token_usage_complete"] is False


def test_bigquery_query_errors_surface_job_id_and_reason(monkeypatch, request) -> None:
    import pytest
    from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("BIGQUERY_USAGE_LOCATION", "US")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    class FailingJob:
        job_id = "job-bad-sql-42"

        def result(self, page_size=None):
            del page_size
            raise RuntimeError("400 Unrecognized name: expected_weight_total at [175:69]")

    class FailingClient:
        def query(self, sql, job_config=None, location=None):
            del sql, job_config, location
            return FailingJob()

    allocator = BigQueryCostAllocationService(bigquery_client_factory=lambda: FailingClient())
    with pytest.raises(RetryableWorkerError, match="job-bad-sql-42") as exc_info:
        allocator.allocate_day(
            usage_day=date(2026, 11, 22),
            provider_rows=[],
            source_summary={},
        )
    assert "expected_weight_total" in str(exc_info.value)


def test_where_field_filter_uses_keyword_filter_when_supported():
    from common.firestore import where_field_filter

    class KeywordOnlyQuery:
        def __init__(self):
            self.calls = []

        def where(self, *, filter):
            self.calls.append((filter.field_path, filter.op_string, filter.value))
            return self

    query = KeywordOnlyQuery()
    where_field_filter(query, "status", "==", "pending")
    assert query.calls == [("status", "==", "pending")]


def test_bigquery_allocator_container_evidence_passes_work_queue_and_validator(monkeypatch, request):
    import pytest
    from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
    from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
        OpenAICostAdjustmentWorkQueue,
    )
    from services.agent_persistence_worker_v3.app.services.openai_cost_wallet_adjustment import (
        OpenAICostWalletAdjustmentService,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("BIGQUERY_USAGE_LOCATION", "US")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "5")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    class MemSnapshot:
        def __init__(self, doc_id, data):
            self.id = doc_id
            self._data = data
            self.exists = data is not None

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class MemRef:
        def __init__(self, store, path, doc_id):
            self._store = store
            self.path = path
            self.id = doc_id

        def collection(self, name):
            return MemCollection(self._store, f"{self.path}/{name}")

        def set(self, payload, merge=False):
            if merge and self.path in self._store:
                self._store[self.path].update(payload)
            else:
                self._store[self.path] = dict(payload)

    class MemCollection:
        def __init__(self, store, path):
            self._store = store
            self.path = path

        def document(self, doc_id):
            return MemRef(self._store, f"{self.path}/{doc_id}", doc_id)

    class MemBatch:
        def __init__(self, store):
            self._store = store
            self._ops = []

        def set(self, ref, payload, merge=False):
            self._ops.append((ref, payload, merge))

        def commit(self):
            for ref, payload, merge in self._ops:
                ref.set(payload, merge=merge)

    class MemFirestore:
        def __init__(self):
            self.docs = {}

        def collection(self, name):
            return MemCollection(self.docs, name)

        def get_all(self, refs):
            return [MemSnapshot(ref.id, self.docs.get(ref.path)) for ref in refs]

        def batch(self):
            return MemBatch(self.docs)

    def make_allocator(session_record: dict) -> BigQueryCostAllocationService:
        row = {
            "summary_json": json.dumps({"status": "ready", "allocated_cost_nanos": 33_412_900}),
            "billing_subject_id": "customer-a",
            "owner_uid": "uid-a",
            "component_targets_json": json.dumps(
                [
                    {
                        "component_key": "hosted_container_sessions|small",
                        "provider_actual_cost_nanos": 33_412_900,
                        "provisional_assessed_cost_nanos": 0,
                        "allocation_evidence_json": json.dumps(
                            [
                                {
                                    "provider_row_index": 0,
                                    "line_item": "container usage, 1gb",
                                    "weight_kind": "hosted_container_sessions",
                                    "component_key": "hosted_container_sessions|small",
                                    "allocation_basis": "provider_root_agent_turn_elapsed_ms_by_session",
                                    "container_size": "small",
                                    "customer_weight": session_record.get("duration_weight_ms", 12000),
                                    "customer_weight_total": 12000,
                                    "provider_amount_nanos": 33_412_900,
                                    "allocated_cost_nanos": 33_412_900,
                                    "provider_quantity": 0.4455,
                                    "provider_quantity_unit": "duration_minutes",
                                    "quantity_unit": "duration_minutes",
                                    "semantic_quantity_unit": "duration_minutes",
                                    "semantic_quantity_unit_source": "provider",
                                    "duration_weight_total_ms": 12000,
                                    "weight_unit": "milliseconds",
                                    "weight_source": "openai_turn_started_at_completed_at",
                                    "weight_resolution_ms": 1000,
                                    "session_duration_weight_evidence_json": json.dumps([session_record]),
                                }
                            ]
                        ),
                    }
                ]
            ),
        }

        class FakeJob:
            job_id = "job-container-1"

            def result(self, page_size):
                assert page_size == 1000
                return iter([row])

        class FakeClient:
            def query(self, sql, *, job_config, location):
                del sql, job_config, location
                return FakeJob()

        return BigQueryCostAllocationService(bigquery_client_factory=lambda: FakeClient())

    valid_sql_session = {
        "session_id": "sess_abc123",
        "billing_subject_id": "customer-a",
        "owner_uid": "uid-a",
        "container_size": "small",
        "environment_type": "openai_hosted",
        "session_created_at": "2026-11-29T14:15:00.123456Z",
        "active_day": "2026-11-29",
        "activity_basis": [
            "session_created_in_cost_day",
            "thread_last_message_in_cost_day",
            "turn_in_cost_day",
        ],
        "duration_weight_ms": 12000,
        "duration_weight_total_ms": 12000,
        "duration_weight_complete": True,
        "duration_weight_source": "openai_turn_started_at_completed_at",
        "duration_weight_resolution_ms": 1000,
        "ledger_turn_count": 2,
        "reported_root_turn_count": 2,
        "missing_turn_count": 0,
        "provider_row_index": 0,
        "provider_line_item": "container usage, 1gb",
        "provider_amount_nanos": 33_412_900,
        "provider_quantity": 0.4455,
        "provider_quantity_unit": "duration_minutes",
        "session_allocated_cost_nanos": 33_412_900,
    }
    firestore = MemFirestore()
    wallet_service = OpenAICostWalletAdjustmentService(firestore_client_factory=lambda: firestore)
    queue = OpenAICostAdjustmentWorkQueue(
        firestore_client_factory=lambda: firestore,
        wallet_adjustment_service=wallet_service,
    )
    _, customer_rows = make_allocator(valid_sql_session).allocate_day(
        usage_day=date(2026, 11, 29),
        provider_rows=[],
    )
    manifest = queue.materialize_day_pages(
        project_id="proj_test123",
        day_start=datetime(2026, 11, 29, tzinfo=timezone.utc),
        customer_rows=customer_rows,
    )
    assert manifest["status"] == "ready"
    assert manifest["queued_customer_count"] == 1

    evidence_docs = [
        value
        for path, value in firestore.docs.items()
        if "/container_session_evidence/" in path
    ]
    assert len(evidence_docs) == 1
    persisted = evidence_docs[0]
    assert persisted["session_created_at"] == datetime(2026, 11, 29, 14, 15, 0, 123456, tzinfo=timezone.utc)
    assert persisted["activity_basis"] == [
        "session_created_in_cost_day",
        "thread_last_message_in_cost_day",
        "turn_in_cost_day",
    ]
    assert persisted["ledger_turn_count"] == 2
    assert persisted["reported_root_turn_count"] == 2
    assert persisted["missing_turn_count"] == 0
    assert persisted["duration_weight_total_ms"] == 12000
    assert persisted["provider_line_item"] == "container usage, 1gb"
    assert persisted["provider_amount_nanos"] == 33_412_900
    assert persisted["provider_quantity"] == 0.4455
    assert persisted["provider_quantity_unit"] == "duration_minutes"

    # Malformed timestamp returned from BigQuery JSON must fail immediately while parsing.
    bad_ts_session = {**valid_sql_session, "session_created_at": "2026-11-29"}
    _, bad_ts_rows = make_allocator(bad_ts_session).allocate_day(
        usage_day=date(2026, 11, 29),
        provider_rows=[],
    )
    with pytest.raises(RetryableWorkerError, match="invalid hosted-session evidence"):
        list(bad_ts_rows)

    # Missing required session evidence fields from BigQuery must fail validation specifically.
    for omitted_key, expected_pattern in (
        ("session_created_at", "session_created_at"),
        ("activity_basis", "activity_basis"),
        ("ledger_turn_count", "turn counts"),
        ("duration_weight_total_ms", "duration_weight_total_ms"),
    ):
        incomplete = dict(valid_sql_session)
        incomplete.pop(omitted_key)
        _, rows = make_allocator(incomplete).allocate_day(
            usage_day=date(2026, 11, 29),
            provider_rows=[],
        )
        with pytest.raises(RetryableWorkerError, match=expected_pattern):
            queue.materialize_day_pages(
                project_id="proj_test123",
                day_start=datetime(2026, 11, 29, tzinfo=timezone.utc),
                customer_rows=rows,
            )


def test_bigquery_outbox_reservation_and_session_activity_multi_table_export(
    monkeypatch, request
):
    from common.bigquery_outbox import (
        build_reservation_outbox_doc,
        build_session_activity_outbox_doc,
    )
    from services.agent_persistence_worker_v3.app.services.bigquery_usage import (
        BigQueryUsageExportService,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("BIGQUERY_USAGE_LOCATION", "US")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    created_at = datetime(2026, 11, 29, 14, 15, tzinfo=timezone.utc)
    res_pair = build_reservation_outbox_doc(
        reservation_id="res-1",
        reservation={
            "reservation_id": "res-1",
            "billing_subject_id": "cust-1",
            "uid": "uid-1",
            "session_id": "sess-1",
            "turn_id": "turn-1",
            "status": "settled",
            "billing_model": "gpt-6-luna",
            "created_at": created_at,
            "captured_at": created_at,
        },
        project_id="proj_test123",
        shard_count=5,
        now=created_at,
    )
    assert res_pair is not None
    res_id, res_doc = res_pair
    assert res_doc["record_type"] == "billing_reservation"
    assert res_doc["fact"]["usage_day"] == "2026-11-29"

    act_pair = build_session_activity_outbox_doc(
        thread={
            "thread_id": "thread-1",
            "session_id": "sess-1",
            "billing_subject_id": "cust-1",
            "uid": "uid-1",
            "last_message_at": created_at,
            "openai_session_attribution_version": 1,
            "openai_session_created_at": created_at,
            "openai_environment_type": "openai_hosted",
            "openai_container_size": "small",
        },
        project_id="proj_test123",
        activity_basis="last_message_at",
        shard_count=5,
        now=created_at,
    )
    assert act_pair is not None
    act_id, act_doc = act_pair
    assert act_doc["record_type"] == "session_activity"
    assert act_doc["fact"]["activity_basis"] == "last_message_at"

    class OutboxSnap:
        def __init__(self, ref, data):
            self.reference = ref
            self.id = ref.id
            self._data = data
            self.exists = data is not None

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class OutboxRef:
        def __init__(self, store, path, doc_id):
            self._store = store
            self.path = path
            self.id = doc_id

        def get(self, transaction=None):
            return OutboxSnap(self, self._store.get(self.path))

        def set(self, payload, merge=False):
            from google.cloud import firestore as _fs

            if merge and self.path in self._store:
                for key, val in payload.items():
                    if val is _fs.DELETE_FIELD:
                        self._store[self.path].pop(key, None)
                    else:
                        self._store[self.path][key] = val
            else:
                self._store[self.path] = {
                    k: v for k, v in payload.items() if v is not _fs.DELETE_FIELD
                }

        def delete(self):
            self._store.pop(self.path, None)

    class OutboxQuery:
        def __init__(self, store, prefix):
            self._store = store
            self._prefix = prefix
            self._filters = []
            self._limit = 100

        def where(self, field=None, op=None, bound=None, filter=None):
            if filter is not None:
                field, op, bound = filter.field_path, filter.op_string, filter.value
            self._filters.append((field, op, bound))
            return self

        def limit(self, count):
            self._limit = count
            return self

        def stream(self):
            matches = []
            for path, data in sorted(self._store.items()):
                if not path.startswith(f"{self._prefix}/"):
                    continue
                ok = True
                for field, op, bound in self._filters:
                    val = data.get(field)
                    if op == "==":
                        ok = val == bound
                    elif op == "<=":
                        ok = val is not None and val <= bound
                    if not ok:
                        break
                if ok:
                    doc_id = path.split("/", 1)[1]
                    matches.append(OutboxSnap(OutboxRef(self._store, path, doc_id), data))
            return matches[: self._limit]

    class OutboxCollection:
        def __init__(self, store, name):
            self._store = store
            self._name = name

        def document(self, doc_id):
            return OutboxRef(self._store, f"{self._name}/{doc_id}", doc_id)

        def where(self, *args, **kwargs):
            return OutboxQuery(self._store, self._name).where(*args, **kwargs)

    class OutboxTx:
        def __init__(self):
            self._read_only = False
            self._id = "tx-1"
            self._max_attempts = 5

        def _begin(self, retry_id=None):
            pass

        def _commit(self):
            pass

        def _rollback(self):
            pass

        def _clean_up(self):
            pass

        def get(self, ref):
            return OutboxSnap(ref, ref._store.get(ref.path))

        def update(self, ref, payload):
            ref.set(payload, merge=True)

        def delete(self, ref):
            ref.delete()

    class OutboxFirestore:
        def __init__(self):
            self.docs = {}

        def collection(self, name):
            return OutboxCollection(self.docs, name)

        def transaction(self, max_attempts=5):
            return OutboxTx()

    store = OutboxFirestore()
    col_name = get_settings().bigquery_usage_outbox_collection
    store.docs[f"{col_name}/turn_turn-1"] = {
        "schema_version": 1,
        "record_type": "turn_usage",
        "shard_id": 2,
        "status": "pending",
        "revision": 1,
        "next_attempt_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
        "usage_day": "2026-11-29",
        "fact": {
            "project_id": "proj_test123",
            "turn_id": "turn-1",
            "revision": 1,
            "usage_day": "2026-11-29",
        },
    }
    store.docs[f"{col_name}/{res_id}"] = {
        **res_doc,
        "shard_id": 2,
        "next_attempt_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
    }
    store.docs[f"{col_name}/{act_id}"] = {
        **act_doc,
        "shard_id": 2,
        "next_attempt_at": datetime(2020, 1, 1, tzinfo=timezone.utc),
    }

    inserted_by_table = {}
    fail_activity_once = {"flag": True}

    class FakeBQClient:
        def insert_rows_json(self, table_ref, rows, row_ids=None):
            table_name = table_ref.split(".")[-1]
            if table_name == "session_activity_facts" and fail_activity_once["flag"]:
                fail_activity_once["flag"] = False
                return [{"index": 0, "errors": [{"reason": "backendError", "message": "retry"}]}]
            inserted_by_table.setdefault(table_name, []).extend(rows)
            return []

    svc = BigQueryUsageExportService(
        firestore_client_factory=lambda: store,
        bigquery_client_factory=lambda: FakeBQClient(),
    )
    summary = svc.export_shard_sync(shard_id=2)
    assert summary.exported == 2
    assert summary.failed == 1
    assert len(inserted_by_table["turn_usage_facts"]) == 1
    assert len(inserted_by_table["billing_reservation_facts"]) == 1
    # Failed table leaves its outbox item retryable while committed tables were deleted.
    assert f"{col_name}/turn_turn-1" not in store.docs
    assert f"{col_name}/{res_id}" not in store.docs
    assert f"{col_name}/{act_id}" in store.docs
    # Retry clears remaining activity row.
    store.docs[f"{col_name}/{act_id}"]["next_attempt_at"] = datetime(
        2020, 1, 1, tzinfo=timezone.utc
    )
    retry_summary = svc.export_shard_sync(shard_id=2)
    assert retry_summary.exported == 1
    assert retry_summary.failed == 0
    assert len(inserted_by_table["session_activity_facts"]) == 1
    assert store.docs == {}


def test_allocation_staging_sql_and_stream_allocated_shard(monkeypatch, request):
    from services.agent_persistence_worker_v3.app.services.bigquery_usage import (
        _allocation_staging_sql,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("BIGQUERY_USAGE_LOCATION", "US")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    sql = _allocation_staging_sql(
        project="project_test",
        dataset="usage_test",
        openai_project="proj_test123",
    )
    delete_stmt = sql.split("DELETE FROM `project_test.usage_test.daily_customer_allocation_targets`", 1)[1].split(";", 1)[0]
    assert "usage_day = @usage_day" in delete_stmt
    assert "project_id = @openai_project_id" in delete_stmt
    assert "generation = @generation" in delete_stmt
    assert "INSERT INTO `project_test.usage_test.daily_customer_allocation_targets`" in sql
    assert "MOD(ABS(FARM_FINGERPRINT(billing_subject_id)), @shard_count)" in sql
    assert "SELECT summary_json FROM summary;" in sql

    queries_run = []

    class FakeJob:
        def __init__(self, rows):
            self._rows = rows

        def result(self, page_size=1000):
            return list(self._rows)

    class FakeBQ:
        def query(self, sql_text, job_config=None, location=None):
            queries_run.append((sql_text, job_config.query_parameters))
            if "INSERT INTO" in sql_text:
                return FakeJob([{"summary_json": json.dumps({"status": "ready", "allocated_customer_count": 2})}])
            return FakeJob(
                [
                    {
                        "billing_subject_id": "cust-1",
                        "owner_uid": "uid-1",
                        "component_targets_json": json.dumps(
                            [
                                {
                                    "component_key": "hosted_container_sessions|1gb",
                                    "provider_actual_cost_nanos": 500,
                                    "provisional_assessed_cost_nanos": 0,
                                    "allocation_evidence_json": json.dumps(
                                        [
                                            {
                                                "component_key": "hosted_container_sessions|1gb",
                                                "session_duration_weight_evidence_json": json.dumps(
                                                    [
                                                        {
                                                            "session_id": "sess-1",
                                                            "session_created_at": "2026-11-29T10:00:00.000000Z",
                                                            "activity_basis": ["turn_in_cost_day"],
                                                            "ledger_turn_count": 1,
                                                            "reported_root_turn_count": 1,
                                                            "missing_turn_count": 0,
                                                            "duration_weight_total_ms": 1000,
                                                        }
                                                    ]
                                                ),
                                            }
                                        ]
                                    ),
                                }
                            ]
                        ),
                    }
                ]
            )

    allocator = BigQueryCostAllocationService(bigquery_client_factory=lambda: FakeBQ())
    summary = allocator.allocate_day_to_table(
        usage_day=date(2026, 11, 29),
        provider_rows=[],
        generation="gen-abc",
        shard_count=5,
        source_summary={"missing_session_id_turn_count": 0, "unattributed_turn_count": 0},
    )
    assert summary["allocated_customer_count"] == 2
    stage_param_names = {p.name: p.value for p in queries_run[0][1]}
    assert stage_param_names["generation"] == "gen-abc"
    assert stage_param_names["shard_count"] == 5

    shard_rows = list(
        allocator.stream_allocated_shard(
            usage_day=date(2026, 11, 29),
            generation="gen-abc",
            shard_id=3,
        )
    )
    assert len(shard_rows) == 1
    subject_id, meta, targets = shard_rows[0]
    assert subject_id == "cust-1"
    assert meta == {"owner_uid": "uid-1"}
    sess = targets["hosted_container_sessions|1gb"]["allocation_evidence"][0][
        "session_duration_weight_evidence"
    ][0]
    assert sess["session_created_at"] == datetime(2026, 11, 29, 10, 0, tzinfo=timezone.utc)


def test_work_queue_skips_unchanged_completed_customer_and_finalizes_sharded_manifest(
    monkeypatch, request
):
    from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
        OpenAICostAdjustmentWorkQueue,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "2")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    class Snap:
        def __init__(self, doc_id, data):
            self.id = doc_id
            self._data = data
            self.exists = data is not None

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class Ref:
        def __init__(self, store, path, doc_id):
            self._store = store
            self.path = path
            self.id = doc_id

        def get(self):
            return Snap(self.id, self._store.get(self.path))

        def set(self, payload, merge=False):
            if merge and self.path in self._store:
                self._store[self.path].update(payload)
            else:
                self._store[self.path] = dict(payload)

    class Batch:
        def __init__(self):
            self.ops = []

        def set(self, ref, payload, merge=False):
            self.ops.append((ref, payload, merge))

        def commit(self):
            for ref, payload, merge in self.ops:
                ref.set(payload, merge=merge)

    class Tx:
        def __init__(self):
            self._read_only = False
            self._id = "tx-1"
            self._max_attempts = 5

        def _begin(self, retry_id=None):
            pass

        def _commit(self):
            pass

        def _rollback(self):
            pass

        def _clean_up(self):
            pass

        def get(self, ref):
            return ref.get()

        def set(self, ref, payload, merge=False):
            ref.set(payload, merge=merge)

    class Store:
        def __init__(self):
            self.docs = {}

        def collection(self, name):
            class Col:
                def __init__(self, s, n):
                    self.s = s
                    self.n = n

                def document(self, doc_id):
                    return Ref(self.s.docs, f"{self.n}/{doc_id}", doc_id)

            return Col(self, name)

        def get_all(self, refs):
            return [r.get() for r in refs]

        def batch(self):
            return Batch()

        def transaction(self, max_attempts=5):
            return Tx()

    prepare_calls = 0

    class FakeWalletService:
        def prepare_component_settlements(self, **kwargs):
            nonlocal prepare_calls
            prepare_calls += 1
            return kwargs["component_settlements"]

    store = Store()
    queue = OpenAICostAdjustmentWorkQueue(
        firestore_client_factory=lambda: store,
        wallet_adjustment_service=FakeWalletService(),
    )
    row = (
        "cust-1",
        {"owner_uid": "uid-1"},
        {
            "input_uncached_tokens|gpt-6-luna": {
                "provider_actual_cost_nanos": 1000,
                "provisional_assessed_cost_nanos": 900,
                "allocation_evidence": [],
            }
        },
    )
    day_start = datetime(2026, 11, 29, tzinfo=timezone.utc)
    first_manifest = queue.materialize_day_pages(
        project_id="proj_test123",
        day_start=day_start,
        customer_rows=[row],
    )
    assert first_manifest["queued_customer_count"] == 1
    assert prepare_calls == 1

    # Simulate adjustment completion; second materialization must skip BEFORE calling prepare_component_settlements.
    col = get_settings().openai_cost_adjustment_work_collection
    work_keys = [
        k for k, v in store.docs.items() if k.startswith(f"{col}/") and v.get("record_type") == "customer_adjustment"
    ]
    assert len(work_keys) == 1
    store.docs[work_keys[0]]["status"] = "complete"
    second_manifest = queue.materialize_day_pages(
        project_id="proj_test123",
        day_start=day_start,
        customer_rows=[row],
    )
    assert prepare_calls == 1
    assert second_manifest["queued_customer_count"] == 0
    assert second_manifest["unchanged_complete_customer_count"] == 1

    # Sharded materialization: final shard transitions manifest from materializing -> ready.
    generation = queue.begin_day_materialization(
        project_id="proj_test123",
        day_start=day_start,
        expected_shard_count=2,
    )
    stale = queue.materialize_shard_pages(
        project_id="proj_test123",
        day_start=day_start,
        generation="stale-gen",
        shard_id=0,
        expected_shard_count=2,
        customer_rows=[row],
    )
    assert stale["status"] == "superseded"

    s0 = queue.materialize_shard_pages(
        project_id="proj_test123",
        day_start=day_start,
        generation=generation,
        shard_id=0,
        expected_shard_count=2,
        customer_rows=[row],
    )
    assert s0["manifest_ready"] is False
    manifest_key = f"{col}/day_{first_manifest['manifest_id']}"
    assert store.docs[manifest_key]["status"] == "materializing"

    s1 = queue.materialize_shard_pages(
        project_id="proj_test123",
        day_start=day_start,
        generation=generation,
        shard_id=1,
        expected_shard_count=2,
        customer_rows=[],
    )
    assert s1["manifest_ready"] is True
    assert s1["manifest_queued_customer_count"] == 0
    assert store.docs[manifest_key]["status"] == "ready"
    assert store.docs[manifest_key]["materialized_customer_count"] == 1


def test_work_queue_drain_distinguishes_due_from_deferred_pending_work(monkeypatch, request):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace
    from services.agent_persistence_worker_v3.app.core.config import get_settings
    from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
        OpenAICostAdjustmentWorkQueue,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "2")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_BATCH_SIZE", "1")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    col_name = get_settings().openai_cost_adjustment_work_collection
    now = datetime.now(timezone.utc)

    class Snap:
        def __init__(self, doc_id, data, ref):
            self.id = doc_id
            self._data = data
            self.exists = data is not None
            self.reference = ref

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class Ref:
        def __init__(self, store, path, doc_id):
            self._store = store
            self.path = path
            self.id = doc_id

        def get(self):
            return Snap(self.id, self._store.get(self.path), self)

        def set(self, payload, merge=False):
            if merge and self.path in self._store:
                self._store[self.path].update(payload)
            else:
                self._store[self.path] = dict(payload)

    class Store:
        def __init__(self, docs):
            self.docs = docs

        def collection(self, name):
            store = self

            class Col:
                def document(self, doc_id):
                    return Ref(store.docs, f"{name}/{doc_id}", doc_id)

                def stream(self):
                    prefix = f"{name}/"
                    return [
                        Snap(k[len(prefix) :], v, Ref(store.docs, k, k[len(prefix) :]))
                        for k, v in store.docs.items()
                        if k.startswith(prefix)
                    ]

            return Col()

        def transaction(self, max_attempts=5):
            class Tx:
                _read_only = False
                _id = "tx-drain"
                _max_attempts = max_attempts

                def _begin(self, retry_id=None):
                    pass

                def _commit(self):
                    pass

                def _rollback(self):
                    pass

                def _clean_up(self):
                    pass

                def get(self, ref):
                    return ref.get()

                def set(self, ref, payload, merge=False):
                    ref.set(payload, merge=merge)

            return Tx()

    def _work_doc(doc_id, next_attempt_at):
        return {
            "record_type": "customer_adjustment",
            "manifest_id": "2026-11-29_abc",
            "generation": "gen-1",
            "cost_day": "2026-11-29",
            "project_id": "proj_test123",
            "billing_subject_id": f"subj-{doc_id}",
            "owner_uid": f"uid-{doc_id}",
            "component_settlements": {},
            "shard_id": 0,
            "status": "pending",
            "next_attempt_at": next_attempt_at,
        }

    docs = {
        f"{col_name}/day_2026-11-29_abc": {
            "status": "ready",
            "generation": "gen-1",
        },
        f"{col_name}/due-1": _work_doc("due-1", now - timedelta(seconds=30)),
        f"{col_name}/future-backoff": _work_doc("future-backoff", now + timedelta(seconds=300)),
    }
    store = Store(docs)

    class FakeWallet:
        def apply_sync(self, **_kwargs):
            return SimpleNamespace(
                failed_components=[],
                charged_nanos=100,
                debt_added_nanos=0,
                refunded_nanos=0,
            )

    queue = OpenAICostAdjustmentWorkQueue(
        firestore_client_factory=lambda: store,
        wallet_adjustment_service=FakeWallet(),
    )
    first = queue.drain_shard(shard_id=0)
    assert first["completed_count"] == 1
    assert first["has_pending_work"] is True
    assert first["has_due_pending_work"] is False
    assert isinstance(docs[f"{col_name}/due-1"].get("expire_at"), datetime)
    assert docs[f"{col_name}/future-backoff"].get("expire_at") is None

    # Adding a second immediately due item must mark has_due_pending_work True.
    docs[f"{col_name}/due-2"] = _work_doc("due-2", now - timedelta(seconds=10))
    docs[f"{col_name}/due-3"] = _work_doc("due-3", now - timedelta(seconds=5))
    second = queue.drain_shard(shard_id=0)
    assert second["completed_count"] == 1
    assert second["has_due_pending_work"] is True


def test_get_day_max_source_timestamp_and_cloud_tasks_dispatcher(monkeypatch, request):
    import httpx
    from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
    from services.agent_persistence_worker_v3.app.services.cloud_tasks import (
        CloudTasksDispatcher,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("BIGQUERY_USAGE_DATASET_ID", "usage_test")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    captured_sql = []

    class FakeBQ:
        def query(self, sql_text, job_config=None, location=None):
            captured_sql.append(sql_text)

            class J:
                def result(self):
                    return [{"max_source_timestamp": "2026-11-29T12:00:00.000000Z"}]

            return J()

    agg = BigQueryUsageAggregationService(bigquery_client_factory=lambda: FakeBQ())
    ts = agg.get_day_max_source_timestamp(date(2026, 11, 29))
    assert ts == "2026-11-29T12:00:00.000000Z"
    assert "turn_usage_facts" in captured_sql[0]
    assert "billing_reservation_facts" in captured_sql[0]
    assert "session_activity_facts" in captured_sql[0]

    requests_made = []
    responses = iter([httpx.Response(200, json={"name": "task-1"}), httpx.Response(409, json={}), httpx.Response(503, text="unavailable")])

    dispatcher = CloudTasksDispatcher(
        project_id="project_test",
        location="us-central1",
        queue_name="cost-tasks",
        service_account_email="worker@project_test.iam.gserviceaccount.com",
        token_provider=lambda: "tok-123",
        http_client_factory=lambda: httpx.Client(
            transport=httpx.MockTransport(lambda req: (requests_made.append(req), next(responses))[1])
        ),
    )
    created = dispatcher.create_http_task(
        target_url="https://worker.example.run/internal/billing/reconcile-openai-costs/day",
        payload={"cost_day": "2026-11-29"},
        task_id="reconcile-day-2026-11-29",
    )
    assert created["name"] == "task-1"
    dup = dispatcher.create_http_task(
        target_url="https://worker.example.run/internal/billing/reconcile-openai-costs/day",
        payload={"cost_day": "2026-11-29"},
        task_id="reconcile-day-2026-11-29",
    )
    assert dup["already_exists"] is True
    with __import__("pytest").raises(RetryableWorkerError, match="HTTP 503"):
        dispatcher.create_http_task(
            target_url="https://worker.example.run/internal/billing/reconcile-openai-costs/day",
            payload={"cost_day": "2026-11-29"},
        )


def test_has_ledger_for_day_queries_usage_day_without_created_at_index(monkeypatch, request):
    from datetime import date
    from services.agent_persistence_worker_v3.app.core.config import get_settings
    from services.agent_persistence_worker_v3.app.services.bigquery_usage import (
        BigQueryUsageExportService,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    observed_filters = []

    class FakeSnap:
        def __init__(self, data):
            self._data = data

        def to_dict(self):
            return self._data

    class FakeQuery:
        def __init__(self, rows):
            self._rows = rows

        def where(self, *args, **kwargs):
            if "filter" in kwargs:
                flt = kwargs["filter"]
                observed_filters.append((flt.field_path, flt.op_string, flt.value))
            elif args:
                observed_filters.append(args)
            return self

        def limit(self, _n):
            return self

        def stream(self):
            return iter(self._rows)

    class FakeFirestore:
        def __init__(self, rows):
            self._rows = rows

        def collection(self, _name):
            return FakeQuery(self._rows)

    present = BigQueryUsageExportService(
        firestore_client_factory=lambda: FakeFirestore([FakeSnap({"usage_day": "2026-11-29"})]),
        bigquery_client_factory=lambda: None,
    )
    assert present.has_ledger_for_day(date(2026, 11, 29)) is True
    assert observed_filters == [("usage_day", "==", "2026-11-29")]

    observed_filters.clear()
    empty = BigQueryUsageExportService(
        firestore_client_factory=lambda: FakeFirestore([]),
        bigquery_client_factory=lambda: None,
    )
    assert empty.has_ledger_for_day(date(2026, 11, 28)) is False
    assert observed_filters == [("usage_day", "==", "2026-11-28")]


def test_work_queue_interleaved_generation_aborts_stale_page_and_shard_writes(monkeypatch, request):
    from services.agent_persistence_worker_v3.app.core.config import get_settings
    from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
        OpenAICostAdjustmentWorkQueue,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "2")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    class Snap:
        def __init__(self, doc_id, data):
            self.id = doc_id
            self._data = data
            self.exists = data is not None

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class Ref:
        def __init__(self, store, path, doc_id):
            self._store = store
            self.path = path
            self.id = doc_id

        def get(self):
            return Snap(self.id, self._store.get(self.path))

        def set(self, payload, merge=False):
            if merge and self.path in self._store:
                self._store[self.path].update(payload)
            else:
                self._store[self.path] = dict(payload)

    class Store:
        def __init__(self):
            self.docs = {}
            self.on_get_all = None
            self.on_tx_get = None

        def collection(self, name):
            store = self

            class Col:
                def document(self, doc_id):
                    return Ref(store.docs, f"{name}/{doc_id}", doc_id)

            return Col()

        def get_all(self, refs):
            result = [r.get() for r in refs]
            if self.on_get_all is not None:
                callback = self.on_get_all
                self.on_get_all = None
                callback()
            return result

        def transaction(self, max_attempts=5):
            store = self

            class Tx:
                _read_only = False
                _id = "tx-interleave"
                _max_attempts = max_attempts

                def _begin(self, retry_id=None):
                    pass

                def _commit(self):
                    pass

                def _rollback(self):
                    pass

                def _clean_up(self):
                    pass

                def get(self, ref):
                    if store.on_tx_get is not None:
                        callback = store.on_tx_get
                        store.on_tx_get = None
                        callback(ref)
                    return ref.get()

                def set(self, ref, payload, merge=False):
                    ref.set(payload, merge=merge)

            return Tx()

    class FakeWalletService:
        def prepare_component_settlements(self, **kwargs):
            return kwargs["component_settlements"]

    store = Store()
    queue = OpenAICostAdjustmentWorkQueue(
        firestore_client_factory=lambda: store,
        wallet_adjustment_service=FakeWalletService(),
    )
    day_start = datetime(2026, 11, 29, tzinfo=timezone.utc)
    gen1 = queue.begin_day_materialization(
        project_id="proj_test123",
        day_start=day_start,
        expected_shard_count=2,
    )
    row_gen1 = (
        "cust-1",
        {"owner_uid": "uid-1"},
        {
            "input_uncached_tokens|gpt-6-luna": {
                "provider_actual_cost_nanos": 1000,
                "provisional_assessed_cost_nanos": 900,
                "allocation_evidence": [],
            }
        },
    )
    row_gen2 = (
        "cust-1",
        {"owner_uid": "uid-1"},
        {
            "input_uncached_tokens|gpt-6-luna": {
                "provider_actual_cost_nanos": 2500,
                "provisional_assessed_cost_nanos": 900,
                "allocation_evidence": [],
            }
        },
    )

    col = get_settings().openai_cost_adjustment_work_collection
    gen2_holder = {}

    def _start_and_finish_gen2_after_get_all():
        # Gen 1 already passed initial manifest check and client.get_all(refs);
        # now Gen 2 starts and materializes cust-1 for shard 0 before Gen 1 commits.
        gen2 = queue.begin_day_materialization(
            project_id="proj_test123",
            day_start=day_start,
            expected_shard_count=2,
        )
        gen2_holder["gen2"] = gen2
        queue.materialize_shard_pages(
            project_id="proj_test123",
            day_start=day_start,
            generation=gen2,
            shard_id=0,
            expected_shard_count=2,
            customer_rows=[row_gen2],
        )

    store.on_get_all = _start_and_finish_gen2_after_get_all
    res1 = queue.materialize_shard_pages(
        project_id="proj_test123",
        day_start=day_start,
        generation=gen1,
        shard_id=0,
        expected_shard_count=2,
        customer_rows=[row_gen1],
    )
    assert res1["status"] == "superseded"
    work_docs = [
        v for k, v in store.docs.items()
        if k.startswith(f"{col}/") and v.get("record_type") == "customer_adjustment"
    ]
    assert len(work_docs) == 1
    assert work_docs[0]["generation"] == gen2_holder["gen2"]
    assert work_docs[0]["component_settlements"]["input_uncached_tokens|gpt-6-luna"]["provider_actual_cost_nanos"] == 2500

    # Also verify empty-row shard marker write cannot overwrite a newer generation.
    gen3 = gen2_holder["gen2"]
    def _supersede_before_shard_marker(ref):
        if ref.id.startswith("day_"):
            gen4 = queue.begin_day_materialization(
                project_id="proj_test123",
                day_start=day_start,
                expected_shard_count=2,
            )
            gen2_holder["gen4"] = gen4

    store.on_tx_get = _supersede_before_shard_marker
    res_shard_race = queue.materialize_shard_pages(
        project_id="proj_test123",
        day_start=day_start,
        generation=gen3,
        shard_id=1,
        expected_shard_count=2,
        customer_rows=[],
    )
    assert res_shard_race["status"] == "superseded"
    shard1_doc = next(
        v for k, v in store.docs.items()
        if k.endswith("_shard_001")
    ) if any(k.endswith("_shard_001") for k in store.docs) else None
    assert shard1_doc is None


def test_shard_chunked_materialization_keyset_pagination_and_retry_idempotency(
    monkeypatch, request
):
    from services.agent_persistence_worker_v3.app.core.config import get_settings
    from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
        OpenAICostAdjustmentWorkQueue,
    )
    from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
        OpenAICostReconciliationService,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "1")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    # 1) Verify stream_allocated_shard adds keyset cursor & limit parameters cleanly.
    recorded_queries = []

    class FakeJob:
        def __init__(self, rows):
            self._rows = rows

        def result(self, page_size=1000):
            return list(self._rows)

    class FakeBQ:
        def query(self, sql_text, job_config=None, location=None):
            recorded_queries.append((sql_text, {p.name: p.value for p in job_config.query_parameters}))
            return FakeJob([])

    allocator = BigQueryCostAllocationService(bigquery_client_factory=lambda: FakeBQ())
    list(
        allocator.stream_allocated_shard(
            usage_day=date(2026, 11, 29),
            generation="gen-cursor",
            shard_id=0,
            after_billing_subject_id="cust-02",
            limit=3,
        )
    )
    sql_text, params = recorded_queries[0]
    assert "AND billing_subject_id > @after_billing_subject_id" in sql_text
    assert "LIMIT @limit" in sql_text
    assert params["after_billing_subject_id"] == "cust-02"
    assert params["limit"] == 3

    # 2) Exercise multi-hop chunked materialize_shard_sync + retry idempotency.
    class Snap:
        def __init__(self, doc_id, data):
            self.id = doc_id
            self._data = data
            self.exists = data is not None

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class Ref:
        def __init__(self, store, path, doc_id):
            self._store = store
            self.path = path
            self.id = doc_id

        def get(self):
            return Snap(self.id, self._store.get(self.path))

        def set(self, payload, merge=False):
            if merge and self.path in self._store:
                self._store[self.path].update(payload)
            else:
                self._store[self.path] = dict(payload)

    class Store:
        def __init__(self):
            self.docs = {}

        def collection(self, name):
            store = self

            class Col:
                def document(self, doc_id):
                    return Ref(store.docs, f"{name}/{doc_id}", doc_id)

            return Col()

        def get_all(self, refs):
            return [r.get() for r in refs]

        def transaction(self, max_attempts=5):
            class Tx:
                _read_only = False
                _id = "tx-chunk"
                _max_attempts = max_attempts

                def _begin(self, retry_id=None):
                    pass

                def _commit(self):
                    pass

                def _rollback(self):
                    pass

                def _clean_up(self):
                    pass

                def get(self, ref):
                    return ref.get()

                def set(self, ref, payload, merge=False):
                    ref.set(payload, merge=merge)

            return Tx()

    class FakeWalletService:
        def prepare_component_settlements(self, **kwargs):
            return kwargs["component_settlements"]

    store = Store()
    queue = OpenAICostAdjustmentWorkQueue(
        firestore_client_factory=lambda: store,
        wallet_adjustment_service=FakeWalletService(),
    )
    all_rows = [
        (
            f"cust-{idx:02d}",
            {"owner_uid": f"uid-{idx:02d}"},
            {
                "input_uncached_tokens|gpt-6-luna": {
                    "provider_actual_cost_nanos": 1000 + idx,
                    "provisional_assessed_cost_nanos": 900,
                    "allocation_evidence": [],
                }
            },
        )
        for idx in range(1, 6)
    ]

    class FakeChunkAllocator:
        def stream_allocated_shard(
            self,
            *,
            usage_day,
            generation,
            shard_id,
            after_billing_subject_id=None,
            limit=None,
        ):
            filtered = [
                r for r in all_rows
                if after_billing_subject_id is None or r[0] > after_billing_subject_id
            ]
            if limit is not None:
                filtered = filtered[:limit]
            return iter(filtered)

    service = OpenAICostReconciliationService(
        firestore_client_factory=lambda: store,
    )
    service._adjustment_work_queue = queue
    service._bigquery_cost_allocator = FakeChunkAllocator()

    day_start = datetime(2026, 11, 29, tzinfo=timezone.utc)
    gen = queue.begin_day_materialization(
        project_id="proj_test123",
        day_start=day_start,
        expected_shard_count=1,
    )

    h0 = service.materialize_shard_sync(
        cost_day=date(2026, 11, 29),
        generation=gen,
        shard_id=0,
        hop=0,
        chunk_size=2,
    )
    assert h0["status"] == "materializing"
    assert h0["has_more"] is True
    assert h0["next_cursor"] == "cust-02"
    assert h0["manifest_ready"] is False

    # Re-running hop 0 simulates a Cloud Tasks retry before hop 1; totals stay idempotent.
    h0_retry = service.materialize_shard_sync(
        cost_day=date(2026, 11, 29),
        generation=gen,
        shard_id=0,
        hop=0,
        chunk_size=2,
    )
    assert h0_retry["status"] == "materializing"
    assert h0_retry["next_cursor"] == "cust-02"

    h1 = service.materialize_shard_sync(
        cost_day=date(2026, 11, 29),
        generation=gen,
        shard_id=0,
        after_billing_subject_id=h0["next_cursor"],
        hop=1,
        chunk_size=2,
    )
    assert h1["status"] == "materializing"
    assert h1["has_more"] is True
    assert h1["next_cursor"] == "cust-04"
    assert h1["manifest_ready"] is False

    # Roll over to segment=1, hop=0 (proving s0_h0 and s1_h0 never collide).
    h2 = service.materialize_shard_sync(
        cost_day=date(2026, 11, 29),
        generation=gen,
        shard_id=0,
        after_billing_subject_id=h1["next_cursor"],
        segment=1,
        hop=0,
        chunk_size=2,
    )
    assert h2["status"] == "ready"
    assert h2["segment"] == 1
    assert h2["has_more"] is False
    assert h2["next_cursor"] is None
    assert h2["materialized_customer_count"] == 5
    assert h2["queued_customer_count"] == 5
    assert h2["manifest_ready"] is True
    assert h2["manifest_queued_customer_count"] == 5

    col = get_settings().openai_cost_adjustment_work_collection
    shard_doc = store.docs[f"{col}/day_{h2['manifest_id']}_shard_000"]
    assert set(shard_doc["chunk_summaries"].keys()) == {"s0_h0", "s0_h1", "s1_h0"}
    manifest_doc = store.docs[f"{col}/day_{h2['manifest_id']}"]
    assert manifest_doc["status"] == "ready"
    assert manifest_doc["materialized_customer_count"] == 5
    assert manifest_doc["queued_customer_count"] == 5

    # Non-advancing cursor guard must raise RetryableWorkerError.
    from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError

    service._bigquery_cost_allocator.stream_allocated_shard = lambda **_kwargs: iter(all_rows[:3])
    with __import__("pytest").raises(RetryableWorkerError, match="failed to advance"):
        service.materialize_shard_sync(
            cost_day=date(2026, 11, 29),
            generation=gen,
            shard_id=0,
            after_billing_subject_id="cust-02",
            segment=0,
            hop=1,
            chunk_size=2,
        )


def test_cleanup_superseded_staging_generations_and_day_supersession_before_dispatch(
    monkeypatch, request
):
    from services.agent_persistence_worker_v3.app.core.config import get_settings
    from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
        OpenAICostReconciliationService,
    )

    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "project_test")
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS", "12")
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS", "7")
    monkeypatch.setenv("OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS", "7")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test123")
    monkeypatch.setenv("OPENAI_COST_PROJECT_EXCLUSIVE", "true")
    monkeypatch.setenv("OPENAI_ADMIN_API_KEY", "admin-secret")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "2")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    cleanup_queries = []

    class FakeCleanupJob:
        def result(self):
            return []

    class FakeBQ:
        def query(self, sql_text, job_config=None, location=None):
            cleanup_queries.append(
                (sql_text, {p.name: p.value for p in job_config.query_parameters})
            )
            return FakeCleanupJob()

    allocator = BigQueryCostAllocationService(bigquery_client_factory=lambda: FakeBQ())
    allocator.cleanup_superseded_staging_generations(
        usage_day=date(2026, 11, 22),
        active_generation="gen-2",
    )
    assert len(cleanup_queries) == 1
    sql_text, params = cleanup_queries[0]
    assert "generation != @active_generation" in sql_text
    assert "created_at <" in sql_text
    assert params == {
        "usage_day": date(2026, 11, 22),
        "openai_project_id": "proj_test123",
        "active_generation": "gen-2",
    }

    # Simulate Run 1 getting superseded during allocate_day_to_table by Run 2.
    class Snap:
        def __init__(self, doc_id, data):
            self.id = doc_id
            self._data = data
            self.exists = data is not None

        def to_dict(self):
            return dict(self._data) if self._data is not None else None

    class Ref:
        def __init__(self, store, path, doc_id):
            self._store = store
            self.path = path
            self.id = doc_id

        def get(self):
            return Snap(self.id, self._store.get(self.path))

        def set(self, payload, merge=False):
            if merge and self.path in self._store:
                self._store[self.path].update(payload)
            else:
                self._store[self.path] = dict(payload)

    class Store:
        def __init__(self):
            self.docs = {}

        def collection(self, name):
            store = self

            class Col:
                def document(self, doc_id):
                    return Ref(store.docs, f"{name}/{doc_id}", doc_id)

            return Col()

        def get_all(self, refs):
            return [r.get() for r in refs]

    store = Store()
    service = OpenAICostReconciliationService(
        firestore_client_factory=lambda: store,
        now=lambda: datetime(2026, 11, 24, 18, tzinfo=timezone.utc),
    )
    monkeypatch.setattr(
        service._bigquery_usage_export, "mirror_provider_cost_rows", lambda **kwargs: len(kwargs["rows"])
    )
    monkeypatch.setattr(service._bigquery_usage_export, "has_pending_for_day", lambda _d: False)
    monkeypatch.setattr(
        service._bigquery_usage_aggregation,
        "get_day_max_source_timestamp",
        lambda _d: "2026-11-23T01:00:00.000000Z",
    )
    monkeypatch.setattr(
        service._bigquery_usage_aggregation,
        "refresh_day",
        lambda _d: {"local_estimate_nanos": 100_000_000, "customer_count": 1},
    )

    def _supersede_during_staging(**kwargs):
        # Run 2 supersedes Run 1's generation while Run 1's BigQuery job runs.
        service._adjustment_work_queue.begin_day_materialization(
            project_id="proj_test123",
            day_start=datetime(2026, 11, 22, tzinfo=timezone.utc),
            expected_shard_count=2,
        )
        return {
            "status": "ready",
            "unallocated_cost_nanos": 0,
            "local_estimate_nanos": 100_000_000,
            "allocated_customer_count": 1,
            "allocated_cost_nanos": 100_000_000,
            "component_statuses_json": "[]",
            "line_item_evidence_json": "[]",
            "local_web_search_calls": 0,
            "web_search_counts_match": True,
            "hosted_session_count": 0,
            "hosted_duration_complete_count": 0,
            "hosted_duration_weight_total_ms": 0,
        }

    monkeypatch.setattr(
        service._bigquery_cost_allocator,
        "allocate_day_to_table",
        _supersede_during_staging,
    )

    enqueued = []

    class FakeDispatcher:
        def create_http_task(self, **kwargs):
            enqueued.append(kwargs)
            return {"name": kwargs.get("task_id")}

    res = service.reconcile_day_sync(
        cost_day=date(2026, 11, 22),
        rows=[
            {
                "project_id": "proj_test123",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna input tokens",
                "amount_usd": "0.10",
                "quantity": 1000,
                "quantity_unit": "tokens",
                "provider_quantity": 1000,
                "provider_quantity_unit": "tokens",
                "semantic_quantity_unit": "tokens",
                "semantic_quantity_unit_source": "quantity_unit",
            }
        ],
        lookback_days=7,
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert res["status"] == "superseded"
    assert res["materialization_tasks_enqueued"] == 0
    assert enqueued == []
    # Run 1 must not clobber openai_costs_collection with the superseded generation.
    assert not any(
        k.startswith(f"{get_settings().openai_costs_collection}/")
        for k in store.docs
    )
