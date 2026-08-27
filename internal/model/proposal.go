package model

import "time"

// GroupSpec identifies an encryption-device group and its opaque shard reference.
// The reference is dispatched but never returned by read APIs.
type GroupSpec struct {
	Name           string   `json:"name"`
	ShardReference string   `json:"shard_reference"`
	Devices        []string `json:"devices"`
}

// ThresholdPolicy is the versioned group-aware quorum carried by a proposal.
type ThresholdPolicy struct {
	MinDevicesPerGroup int `json:"min_devices_per_group"`
	MinQualifiedGroups int `json:"min_qualified_groups"`
}

// ProposalInput contains every signed security-sensitive proposal field.
type ProposalInput struct {
	IdempotencyKey   string          `json:"idempotency_key"`
	TargetEpoch      int64           `json:"target_epoch"`
	Groups           []GroupSpec     `json:"groups"`
	DeadlineSlot     int64           `json:"deadline_slot"`
	ActivationSlot   int64           `json:"activation_slot"`
	SignatureVersion string          `json:"signature_version"`
	CanonicalVersion string          `json:"canonical_version"`
	PolicyVersion    string          `json:"policy_version"`
	Policy           ThresholdPolicy `json:"policy"`
	Signature        string          `json:"signature"`
}

// RotationProposal is the persisted representation of an accepted proposal.
type RotationProposal struct {
	ID                 string          `json:"id"`
	IdempotencyKey     string          `json:"idempotency_key"`
	TargetEpoch        int64           `json:"target_epoch"`
	Groups             []GroupSpec     `json:"groups"`
	DeadlineSlot       int64           `json:"deadline_slot"`
	ActivationSlot     int64           `json:"activation_slot"`
	SignatureVersion   string          `json:"signature_version"`
	CanonicalVersion   string          `json:"canonical_version"`
	PolicyVersion      string          `json:"policy_version"`
	Policy             ThresholdPolicy `json:"policy"`
	PayloadDigest      string          `json:"payload_digest"`
	Signature          string          `json:"-"`
	State              RotationState   `json:"state"`
	StateVersion       int64           `json:"state_version"`
	CreatedAt          time.Time       `json:"created_at"`
	LastRecoverableErr string          `json:"last_recoverable_error,omitempty"`
}

// RotationState is one of the six states approved by the rotation protocol.
type RotationState string

const (
	StateProposed          RotationState = "PROPOSED"
	StatePreinstalling     RotationState = "PREINSTALLING"
	StatePendingActivation RotationState = "PENDING_ACTIVATION"
	StateActivated         RotationState = "ACTIVATED"
	StateRolledBack        RotationState = "ROLLED_BACK"
	StateTerminated        RotationState = "TERMINATED"
)

func (s RotationState) Terminal() bool {
	return s == StateActivated || s == StateRolledBack || s == StateTerminated
}

// FindGroup returns a group only when both group and device membership match.
func (p RotationProposal) FindGroup(group, device string) (GroupSpec, bool) {
	for _, candidate := range p.Groups {
		if candidate.Name != group {
			continue
		}
		for _, member := range candidate.Devices {
			if member == device {
				return candidate, true
			}
		}
	}
	return GroupSpec{}, false
}
