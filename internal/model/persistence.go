package model

import "time"

type DispatchStatus string

const (
	DispatchPending   DispatchStatus = "PENDING"
	DispatchRunning   DispatchStatus = "RUNNING"
	DispatchRetry     DispatchStatus = "RETRY"
	DispatchSucceeded DispatchStatus = "SUCCEEDED"
	DispatchRejected  DispatchStatus = "REJECTED"
)

type DispatchTask struct {
	ID             int64          `json:"id"`
	ProposalID     string         `json:"proposal_id"`
	GroupName      string         `json:"group_name"`
	DeviceID       string         `json:"device_id"`
	ShardReference string         `json:"-"`
	Stage          string         `json:"stage"`
	OperationID    string         `json:"operation_id"`
	Attempts       int            `json:"attempts"`
	NextRetrySlot  int64          `json:"next_retry_slot"`
	LastErrorCode  string         `json:"last_error_code,omitempty"`
	Status         DispatchStatus `json:"status"`
}

type DispatchProgress struct {
	Pending   int `json:"pending"`
	Running   int `json:"running"`
	Retrying  int `json:"retrying"`
	Succeeded int `json:"succeeded"`
	Rejected  int `json:"rejected"`
}

type LeaseStatus string

const (
	LeaseActivating  LeaseStatus = "ACTIVATING"
	LeaseRollingBack LeaseStatus = "ROLLING_BACK"
	LeaseCompleted   LeaseStatus = "COMPLETED"
)

type ActivationLease struct {
	ProposalID    string      `json:"proposal_id"`
	Epoch         int64       `json:"epoch"`
	OperationID   string      `json:"operation_id"`
	Status        LeaseStatus `json:"status"`
	Holder        string      `json:"holder"`
	ExpiresAtSlot int64       `json:"expires_at_slot"`
	Attempts      int         `json:"attempts"`
	UpdatedAt     time.Time   `json:"updated_at"`
}

type DeviceConclusion struct {
	GroupName  string `json:"group_name"`
	DeviceID   string `json:"device_id"`
	Activated  bool   `json:"activated"`
	RolledBack bool   `json:"rolled_back"`
	ErrorCode  string `json:"error_code,omitempty"`
}

type EpochResult struct {
	Epoch          int64              `json:"epoch"`
	ProposalID     string             `json:"proposal_id"`
	FinalState     RotationState      `json:"final_state"`
	ProposalDigest string             `json:"proposal_digest"`
	PolicyVersion  string             `json:"policy_version"`
	FrozenDigest   string             `json:"frozen_digest"`
	Devices        []DeviceConclusion `json:"devices"`
	Reason         string             `json:"reason"`
	ResultDigest   string             `json:"result_digest"`
	PublishedAt    time.Time          `json:"published_at"`
}

type RotationView struct {
	Proposal  RotationProposal     `json:"proposal"`
	Dispatch  DispatchProgress     `json:"dispatch"`
	Aggregate ThresholdAggregate   `json:"aggregate"`
	Frozen    *FrozenParticipation `json:"frozen,omitempty"`
}
