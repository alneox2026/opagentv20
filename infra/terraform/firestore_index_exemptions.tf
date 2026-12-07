locals {
  # Large payload maps and transcript strings are written/read as document
  # data, never used as query predicates. Exempting the parent map also
  # exempts its nested fields, while query and shard fields retain indexes.
  firestore_payload_index_exemptions = {
    for exemption in [
      { collection = var.firestore_billing_ledger_collection, field = "usage" },
      { collection = var.firestore_billing_ledger_collection, field = "pricing" },
      { collection = var.firestore_billing_ledger_collection, field = "pricing_snapshot" },
      { collection = var.firestore_billing_ledger_collection, field = "token_counts" },
      { collection = var.firestore_billing_ledger_collection, field = "billable_tokens" },
      { collection = var.firestore_billing_ledger_collection, field = "infrastructure_metering" },
      { collection = var.firestore_billing_reservations_collection, field = "billing_model" },
      { collection = var.firestore_billing_reservations_collection, field = "billing_estimated_cost_breakdown_usd" },
      { collection = var.firestore_billing_reservations_collection, field = "pricing_snapshot" },
      { collection = var.firestore_session_turn_claims_collection, field = "pricing_snapshot" },
      { collection = var.firestore_threads_collection, field = "last_user_message" },
      { collection = var.firestore_threads_collection, field = "last_assistant_message" },
      { collection = var.firestore_threads_collection, field = "openai_pricing_snapshot" },
      { collection = var.firestore_messages_subcollection, field = "text" },
      { collection = var.firestore_messages_subcollection, field = "metadata" },
      { collection = var.firestore_messages_subcollection, field = "usage" },
      { collection = var.firestore_openai_costs_collection, field = "line_items" },
      { collection = var.firestore_openai_costs_collection, field = "line_item_allocation_evidence" },
      { collection = var.firestore_openai_costs_collection, field = "allocation_fallbacks" },
      { collection = var.firestore_openai_costs_collection, field = "web_search_allocation" },
      { collection = var.firestore_openai_costs_collection, field = "container_allocation" },
      { collection = var.firestore_openai_costs_collection, field = "component_reconciliation" },
      { collection = var.firestore_openai_costs_collection, field = "wallet_adjustments" },
      { collection = var.firestore_openai_cost_allocations_collection, field = "component_settlements" },
      { collection = var.firestore_openai_cost_allocations_collection, field = "allocation_evidence" },
      { collection = var.firestore_openai_cost_review_cases_collection, field = "source_evidence" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "component_settlements" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "allocation_weights" },
      { collection = var.firestore_bigquery_usage_outbox_collection, field = "fact" },
    ] : "${exemption.collection}/${exemption.field}" => exemption
    if (
      exemption.collection != var.firestore_bigquery_usage_outbox_collection ||
      contains(["bigquery_shadow", "bigquery"], var.openai_cost_aggregation_mode)
    )
  }

  # Monotonic timestamps that are never queried standalone cause Firestore hot
  # tablet splits (~500 writes/sec ceiling) and unnecessary index storage.
  # Queried timestamps (e.g. billing_ledger.created_at, expires_at,
  # lease_expires_at, *_next_attempt_at, automatic_retry_until) remain indexed.
  firestore_timestamp_index_exemptions = {
    for exemption in [
      # billing_reservations unqueried timestamps
      { collection = var.firestore_billing_reservations_collection, field = "updated_at" },
      { collection = var.firestore_billing_reservations_collection, field = "settled_at" },
      { collection = var.firestore_billing_reservations_collection, field = "released_at" },
      { collection = var.firestore_billing_reservations_collection, field = "not_submitted_at" },
      { collection = var.firestore_billing_reservations_collection, field = "late_usage_settled_at" },
      { collection = var.firestore_billing_reservations_collection, field = "usage_reconciliation_started_at" },
      { collection = var.firestore_billing_reservations_collection, field = "usage_reconciliation_completed_at" },
      { collection = var.firestore_billing_reservations_collection, field = "usage_reconciliation_manual_review_at" },
      { collection = var.firestore_billing_reservations_collection, field = "provider_submission_started_at" },
      { collection = var.firestore_billing_reservations_collection, field = "provider_terminal_at" },
      { collection = var.firestore_billing_reservations_collection, field = "session_turn_claim_lease_expires_at" },
      { collection = var.firestore_billing_reservations_collection, field = "last_intent_recovery_at" },
      { collection = var.firestore_billing_reservations_collection, field = "billing_batch_claimed_at" },
      { collection = var.firestore_billing_reservations_collection, field = "billing_batch_created_at" },
      { collection = var.firestore_billing_reservations_collection, field = "billing_batch_last_error_at" },
      { collection = var.firestore_billing_reservations_collection, field = "billing_last_authoritative_revision_at" },
      { collection = var.firestore_billing_reservations_collection, field = "outcome_unknown_at" },
      { collection = var.firestore_billing_reservations_collection, field = "submitted_at" },
      { collection = var.firestore_billing_reservations_collection, field = "turn_created_at" },
      { collection = var.firestore_billing_reservations_collection, field = "submission_started_at" },
      # session_turn_claims unqueried timestamps (lease_expires_at remains indexed)
      { collection = var.firestore_session_turn_claims_collection, field = "claimed_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "updated_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "released_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "completed_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "last_recovery_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "provider_submission_started_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "provider_submission_accepted_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "outcome_unknown_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "associated_at" },
      { collection = var.firestore_session_turn_claims_collection, field = "terminal_at" },
      # processed_events (point-lookup only)
      { collection = var.firestore_idempotency_collection, field = "created_at" },
      # bigquery_usage_outbox unqueried timestamps (next_attempt_at remains indexed)
      { collection = var.firestore_bigquery_usage_outbox_collection, field = "created_at" },
      { collection = var.firestore_bigquery_usage_outbox_collection, field = "updated_at" },
      { collection = var.firestore_bigquery_usage_outbox_collection, field = "lease_until" },
      # openai_cost_adjustment_work unqueried timestamps (next_attempt_at & lease_expires_at remain indexed)
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "created_at" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "updated_at" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "completed_at" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "superseded_at" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "materialized_at" },
      { collection = var.firestore_openai_cost_adjustment_work_collection, field = "last_error_at" },
      # billing_ledger unqueried timestamps (`created_at` is also exempted in
      # pure bigquery mode where has_ledger_for_day queries `usage_day` instead).
      { collection = var.firestore_billing_ledger_collection, field = "updated_at" },
      { collection = var.firestore_billing_ledger_collection, field = "settled_at" },
      { collection = var.firestore_billing_ledger_collection, field = "late_settled_at" },
      { collection = var.firestore_billing_ledger_collection, field = "usage_recovered_at" },
      { collection = var.firestore_billing_ledger_collection, field = "created_at" },
      # openai_cost_allocations (point-lookup only)
      { collection = var.firestore_openai_cost_allocations_collection, field = "created_at" },
      { collection = var.firestore_openai_cost_allocations_collection, field = "updated_at" },
      # openai_cost_review_cases unqueried timestamps (automatic_retry_until remains indexed)
      { collection = var.firestore_openai_cost_review_cases_collection, field = "created_at" },
      { collection = var.firestore_openai_cost_review_cases_collection, field = "updated_at" },
      { collection = var.firestore_openai_cost_review_cases_collection, field = "last_checked_at" },
      { collection = var.firestore_openai_cost_review_cases_collection, field = "resolved_at" },
      { collection = var.firestore_openai_cost_review_cases_collection, field = "waived_at" },
    ] : "${exemption.collection}/${exemption.field}" => exemption
    if (
      (
        exemption.collection != var.firestore_bigquery_usage_outbox_collection ||
        contains(["bigquery_shadow", "bigquery"], var.openai_cost_aggregation_mode)
      ) &&
      (
        !(exemption.collection == var.firestore_billing_ledger_collection && exemption.field == "created_at") ||
        var.openai_cost_aggregation_mode == "bigquery"
      )
    )
  }

  # Ephemeral operational collections auto-expire terminal documents via
  # Firestore TTL on `expire_at`, while disabling single-field indexing on it.
  firestore_ttl_collections = toset(concat([
    var.firestore_billing_reservations_collection,
    var.firestore_session_turn_claims_collection,
    var.firestore_idempotency_collection,
    var.firestore_openai_cost_adjustment_work_collection,
  ], contains(["bigquery_shadow", "bigquery"], var.openai_cost_aggregation_mode) ? [
    var.firestore_bigquery_usage_outbox_collection,
  ] : []))
}

resource "google_firestore_field" "payload_index_exemption" {
  for_each = local.firestore_payload_index_exemptions

  project    = var.project_id
  database   = "(default)"
  collection = each.value.collection
  field      = each.value.field

  # Empty index_config disables ascending, descending, and array indexes for
  # this unqueried payload field. Composite indexes remain independently
  # managed by the google_firestore_index resources.
  index_config {}

  depends_on = [google_project_service.apis]
}

resource "google_firestore_field" "timestamp_index_exemption" {
  for_each = local.firestore_timestamp_index_exemptions

  project    = var.project_id
  database   = "(default)"
  collection = each.value.collection
  field      = each.value.field

  index_config {}

  depends_on = [google_project_service.apis]
}

resource "google_firestore_field" "operational_ttl_policy" {
  for_each = local.firestore_ttl_collections

  project    = var.project_id
  database   = "(default)"
  collection = each.value
  field      = "expire_at"

  ttl_config {}
  index_config {}

  depends_on = [google_project_service.apis]
}
