package model

import "time"

// AckStage describes the ordered device confirmation protocol.
type AckStage string

const (
	AckPreinstalled AckStage = "PREINSTALLED"
	AckValidated    AckStage = "VALIDATED"
	AckSlotAccepted AckStage = "SLOT_ACCEPTED"
)

func (s AckStage) Order() int {
	switch s {
	case AckPreinstalled:
		return 1
	case AckValidated:
		return 2
	case AckSlotAccepted:
		return 3
	default:
		return 0
	}
}

type DeviceAcknowledgement struct {
	ID                     int64     `json:"id"`
	ProposalID             string    `json:"proposal_id"`
	DeviceID               string    `json:"device_id"`
	GroupName              string    `json:"group_name"`
	Epoch                  int64     `json:"epoch"`
	IdempotencyToken       string    `json:"idempotency_token"`
	Stage                  AckStage  `json:"stage"`
	AcceptedActivationSlot int64     `json:"accepted_activation_slot"`
	PayloadDigest          string    `json:"payload_digest"`
	Late                   bool      `json:"late"`
	Counted                bool      `json:"counted"`
	CreatedAt              time.Time `json:"created_at"`
}

type AckInput struct {
	ProposalID             string   `json:"proposal_id"`
	DeviceID               string   `json:"device_id"`
	GroupName              string   `json:"group_name"`
	Epoch                  int64    `json:"epoch"`
	IdempotencyToken       string   `json:"idempotency_token"`
	Stage                  AckStage `json:"stage"`
	AcceptedActivationSlot int64    `json:"accepted_activation_slot"`
	PayloadDigest          string   `json:"payload_digest"`
	ExpectedAggregate      int64    `json:"expected_aggregate_version"`
}

type AckOutcome struct {
	Acknowledgement DeviceAcknowledgement `json:"acknowledgement"`
	Counted         bool                  `json:"counted"`
	Late            bool                  `json:"late"`
	Aggregate       ThresholdAggregate    `json:"aggregate"`
	Frozen          *FrozenParticipation  `json:"frozen,omitempty"`
	NoticeCode      string                `json:"notice_code,omitempty"`
}

type ThresholdAggregate struct {
	ProposalID      string         `json:"proposal_id"`
	Version         int64          `json:"version"`
	QualifiedCounts map[string]int `json:"qualified_counts"`
	QualifiedGroups int            `json:"qualified_groups"`
	PolicyVersion   string         `json:"policy_version"`
	UpdatedAt       time.Time      `json:"updated_at"`
}

type Participant struct {
	GroupName string `json:"group_name"`
	DeviceID  string `json:"device_id"`
}

type FrozenParticipation struct {
	ProposalID      string        `json:"proposal_id"`
	Version         int64         `json:"version"`
	Participants    []Participant `json:"participants"`
	Groups          []string      `json:"groups"`
	AckVersionUpper int64         `json:"ack_version_upper"`
	SnapshotDigest  string        `json:"snapshot_digest"`
	FrozenAtSlot    int64         `json:"frozen_at_slot"`
	PolicyVersion   string        `json:"policy_version"`
}
