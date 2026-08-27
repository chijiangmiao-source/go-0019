CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);

CREATE TABLE proposals (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    target_epoch INTEGER NOT NULL UNIQUE,
    groups_json TEXT NOT NULL,
    deadline_slot INTEGER NOT NULL,
    activation_slot INTEGER NOT NULL,
    signature_version TEXT NOT NULL,
    canonical_version TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    policy_json TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    signature TEXT NOT NULL,
    state TEXT NOT NULL,
    state_version INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    last_error TEXT NOT NULL DEFAULT ''
);

CREATE TABLE threshold_aggregates (
    proposal_id TEXT PRIMARY KEY REFERENCES proposals(id),
    version INTEGER NOT NULL,
    counts_json TEXT NOT NULL,
    qualified_groups INTEGER NOT NULL,
    policy_version TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE dispatch_tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    proposal_id TEXT NOT NULL REFERENCES proposals(id),
    group_name TEXT NOT NULL,
    device_id TEXT NOT NULL,
    shard_reference TEXT NOT NULL,
    stage TEXT NOT NULL,
    operation_id TEXT NOT NULL UNIQUE,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_slot INTEGER NOT NULL DEFAULT 0,
    last_error_code TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    UNIQUE(proposal_id, group_name, device_id, stage)
);
CREATE INDEX dispatch_due_idx ON dispatch_tasks(status, next_retry_slot);

CREATE TABLE device_acknowledgements (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    proposal_id TEXT NOT NULL REFERENCES proposals(id),
    device_id TEXT NOT NULL,
    group_name TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    idempotency_token TEXT NOT NULL,
    stage TEXT NOT NULL,
    accepted_activation_slot INTEGER NOT NULL,
    payload_digest TEXT NOT NULL,
    late INTEGER NOT NULL,
    counted INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(device_id, epoch, idempotency_token)
);
CREATE INDEX ack_qualification_idx ON device_acknowledgements(proposal_id, group_name, device_id, stage, counted);

CREATE TABLE frozen_participation (
    proposal_id TEXT PRIMARY KEY REFERENCES proposals(id),
    version INTEGER NOT NULL,
    participants_json TEXT NOT NULL,
    groups_json TEXT NOT NULL,
    ack_version_upper INTEGER NOT NULL,
    snapshot_digest TEXT NOT NULL,
    frozen_at_slot INTEGER NOT NULL,
    policy_version TEXT NOT NULL
);

CREATE TABLE activation_leases (
    proposal_id TEXT PRIMARY KEY REFERENCES proposals(id),
    epoch INTEGER NOT NULL UNIQUE,
    operation_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL,
    holder TEXT NOT NULL,
    expires_at_slot INTEGER NOT NULL,
    attempts INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE epoch_results (
    epoch INTEGER PRIMARY KEY,
    proposal_id TEXT NOT NULL UNIQUE REFERENCES proposals(id),
    final_state TEXT NOT NULL,
    proposal_digest TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    frozen_digest TEXT NOT NULL,
    devices_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    result_digest TEXT NOT NULL UNIQUE,
    published_at TEXT NOT NULL
);

CREATE TRIGGER epoch_results_no_update
BEFORE UPDATE ON epoch_results
BEGIN
    SELECT RAISE(ABORT, 'epoch results are immutable');
END;

CREATE TRIGGER frozen_participation_no_update
BEFORE UPDATE ON frozen_participation
BEGIN
    SELECT RAISE(ABORT, 'frozen participation is immutable');
END;

