package proposal

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

// Canonicalizer produces deterministic signed bytes for a named encoding version.
type Canonicalizer interface {
	Version() string
	Encode(model.ProposalInput) ([]byte, error)
}

// CanonicalV1 uses an explicit, length-prefixed field stream. Sorting group and
// device identifiers makes equivalent requests independent of JSON field/order.
type CanonicalV1 struct{}

func (CanonicalV1) Version() string { return "canon-v1" }

func (CanonicalV1) Encode(input model.ProposalInput) ([]byte, error) {
	groups := append([]model.GroupSpec(nil), input.Groups...)
	sort.Slice(groups, func(i, j int) bool { return groups[i].Name < groups[j].Name })

	var out bytes.Buffer
	writeField := func(name, value string) {
		out.WriteString(strconv.Itoa(len(name)))
		out.WriteByte(':')
		out.WriteString(name)
		out.WriteByte('=')
		out.WriteString(strconv.Itoa(len(value)))
		out.WriteByte(':')
		out.WriteString(value)
		out.WriteByte('\n')
	}
	writeField("canonical_version", input.CanonicalVersion)
	writeField("signature_version", input.SignatureVersion)
	writeField("policy_version", input.PolicyVersion)
	writeField("idempotency_key", input.IdempotencyKey)
	writeField("target_epoch", strconv.FormatInt(input.TargetEpoch, 10))
	writeField("deadline_slot", strconv.FormatInt(input.DeadlineSlot, 10))
	writeField("activation_slot", strconv.FormatInt(input.ActivationSlot, 10))
	writeField("min_devices_per_group", strconv.Itoa(input.Policy.MinDevicesPerGroup))
	writeField("min_qualified_groups", strconv.Itoa(input.Policy.MinQualifiedGroups))
	for _, group := range groups {
		devices := append([]string(nil), group.Devices...)
		sort.Strings(devices)
		writeField("group", group.Name)
		writeField("shard_reference", group.ShardReference)
		for _, device := range devices {
			writeField("device", device)
		}
	}
	return out.Bytes(), nil
}

// CanonicalJSONV2 is a second explicit version that uses JSON over normalized data.
// It demonstrates version selection without silently accepting unknown encodings.
type CanonicalJSONV2 struct{}

func (CanonicalJSONV2) Version() string { return "canon-json-v2" }

func (CanonicalJSONV2) Encode(input model.ProposalInput) ([]byte, error) {
	groups := append([]model.GroupSpec(nil), input.Groups...)
	for i := range groups {
		groups[i].Devices = append([]string(nil), groups[i].Devices...)
		sort.Strings(groups[i].Devices)
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].Name < groups[j].Name })
	payload := struct {
		IdempotencyKey   string                `json:"idempotency_key"`
		TargetEpoch      int64                 `json:"target_epoch"`
		Groups           []model.GroupSpec     `json:"groups"`
		DeadlineSlot     int64                 `json:"deadline_slot"`
		ActivationSlot   int64                 `json:"activation_slot"`
		SignatureVersion string                `json:"signature_version"`
		CanonicalVersion string                `json:"canonical_version"`
		PolicyVersion    string                `json:"policy_version"`
		Policy           model.ThresholdPolicy `json:"policy"`
	}{input.IdempotencyKey, input.TargetEpoch, groups, input.DeadlineSlot,
		input.ActivationSlot, input.SignatureVersion, input.CanonicalVersion,
		input.PolicyVersion, input.Policy}
	return json.Marshal(payload)
}

func validateReference(reference string) bool {
	if len(reference) < 4 || len(reference) > 256 {
		return false
	}
	if strings.ContainsAny(reference, "\x00\r\n") {
		return false
	}
	return strings.HasPrefix(reference, "vault://") ||
		strings.HasPrefix(reference, "kms://") || strings.HasPrefix(reference, "test://")
}

func validateStructure(input model.ProposalInput) error {
	if strings.TrimSpace(input.IdempotencyKey) == "" || len(input.IdempotencyKey) > 128 {
		return apperr.New(apperr.InvalidRequest, "idempotency_key is required and must be at most 128 bytes")
	}
	if input.TargetEpoch <= 0 {
		return apperr.New(apperr.InvalidRequest, "target_epoch must be positive")
	}
	if input.DeadlineSlot <= 0 || input.ActivationSlot <= input.DeadlineSlot {
		return apperr.New(apperr.InvalidRequest, "activation_slot must be after deadline_slot")
	}
	if len(input.Groups) == 0 || len(input.Groups) > 100 {
		return apperr.New(apperr.InvalidRequest, "between 1 and 100 groups are required")
	}
	if input.Policy.MinDevicesPerGroup <= 0 || input.Policy.MinQualifiedGroups <= 0 {
		return apperr.New(apperr.InvalidRequest, "threshold values must be positive")
	}
	if input.Policy.MinQualifiedGroups > len(input.Groups) {
		return apperr.New(apperr.InvalidRequest, "minimum qualified groups exceeds group count")
	}
	seenGroups := make(map[string]struct{}, len(input.Groups))
	seenDevices := make(map[string]struct{})
	for _, group := range input.Groups {
		if strings.TrimSpace(group.Name) == "" || len(group.Name) > 128 {
			return apperr.New(apperr.InvalidRequest, "group name is invalid")
		}
		if _, exists := seenGroups[group.Name]; exists {
			return apperr.New(apperr.InvalidRequest, fmt.Sprintf("duplicate group %q", group.Name))
		}
		seenGroups[group.Name] = struct{}{}
		if !validateReference(group.ShardReference) {
			return apperr.New(apperr.InvalidRequest, fmt.Sprintf("invalid shard reference for group %q", group.Name))
		}
		if len(group.Devices) < input.Policy.MinDevicesPerGroup {
			return apperr.New(apperr.InvalidRequest, fmt.Sprintf("group %q has too few devices", group.Name))
		}
		for _, device := range group.Devices {
			if strings.TrimSpace(device) == "" || len(device) > 128 {
				return apperr.New(apperr.InvalidRequest, "device identity is invalid")
			}
			if _, exists := seenDevices[device]; exists {
				return apperr.New(apperr.InvalidRequest, fmt.Sprintf("device %q appears more than once", device))
			}
			seenDevices[device] = struct{}{}
		}
	}
	return nil
}
