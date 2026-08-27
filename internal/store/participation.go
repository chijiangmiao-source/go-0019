package store

import (
	"context"
	"database/sql"
	"errors"
	"sort"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

func scanFrozen(row proposalScanner) (model.FrozenParticipation, error) {
	var frozen model.FrozenParticipation
	var participantsJSON, groupsJSON string
	err := row.Scan(&frozen.ProposalID, &frozen.Version, &participantsJSON,
		&groupsJSON, &frozen.AckVersionUpper, &frozen.SnapshotDigest,
		&frozen.FrozenAtSlot, &frozen.PolicyVersion)
	if err != nil {
		return frozen, err
	}
	if err := decodeJSON(participantsJSON, &frozen.Participants); err != nil {
		return frozen, err
	}
	if err := decodeJSON(groupsJSON, &frozen.Groups); err != nil {
		return frozen, err
	}
	return frozen, nil
}

const frozenColumns = `proposal_id, version, participants_json, groups_json,
	ack_version_upper, snapshot_digest, frozen_at_slot, policy_version`

func getFrozenOptional(ctx context.Context, q queryRower, proposalID string) (*model.FrozenParticipation, error) {
	frozen, err := scanFrozen(q.QueryRowContext(ctx, "SELECT "+frozenColumns+" FROM frozen_participation WHERE proposal_id=?", proposalID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, apperr.Wrap(apperr.StorageFailure, "read frozen participation", err)
	}
	return &frozen, nil
}

func (s *Store) GetFrozen(ctx context.Context, proposalID string) (*model.FrozenParticipation, error) {
	return getFrozenOptional(ctx, s.db, proposalID)
}

func freezeParticipation(ctx context.Context, tx *sql.Tx, proposal model.RotationProposal, aggregate model.ThresholdAggregate, slot int64) (*model.FrozenParticipation, error) {
	existing, err := getFrozenOptional(ctx, tx, proposal.ID)
	if err != nil || existing != nil {
		return existing, err
	}
	qualified := make(map[string]struct{})
	for group, count := range aggregate.QualifiedCounts {
		if count >= proposal.Policy.MinDevicesPerGroup {
			qualified[group] = struct{}{}
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT group_name, device_id FROM device_acknowledgements
		WHERE proposal_id=? AND counted=1 AND accepted_activation_slot=?
		GROUP BY group_name, device_id HAVING COUNT(DISTINCT stage)=3
		ORDER BY group_name, device_id`, proposal.ID, proposal.ActivationSlot)
	if err != nil {
		return nil, apperr.Wrap(apperr.StorageFailure, "select freeze participants", err)
	}
	defer rows.Close()
	var participants []model.Participant
	for rows.Next() {
		var participant model.Participant
		if err := rows.Scan(&participant.GroupName, &participant.DeviceID); err != nil {
			return nil, apperr.Wrap(apperr.StorageFailure, "scan freeze participant", err)
		}
		if _, include := qualified[participant.GroupName]; include {
			participants = append(participants, participant)
		}
	}
	groups := make([]string, 0, len(qualified))
	for group := range qualified {
		groups = append(groups, group)
	}
	sort.Strings(groups)
	snapshot := struct {
		Participants  []model.Participant `json:"participants"`
		Groups        []string            `json:"groups"`
		PolicyVersion string              `json:"policy_version"`
		AckVersion    int64               `json:"ack_version"`
	}{participants, groups, proposal.PolicyVersion, aggregate.Version}
	digest, err := model.DigestJSON(snapshot)
	if err != nil {
		return nil, apperr.Wrap(apperr.StorageFailure, "digest freeze snapshot", err)
	}
	participantsJSON, err := encodeJSON(participants)
	if err != nil {
		return nil, err
	}
	groupsJSON, err := encodeJSON(groups)
	if err != nil {
		return nil, err
	}
	frozen := &model.FrozenParticipation{ProposalID: proposal.ID, Version: 1,
		Participants: participants, Groups: groups, AckVersionUpper: aggregate.Version,
		SnapshotDigest: digest, FrozenAtSlot: slot, PolicyVersion: proposal.PolicyVersion}
	if _, err := tx.ExecContext(ctx, `INSERT INTO frozen_participation(
		proposal_id, version, participants_json, groups_json, ack_version_upper,
		snapshot_digest, frozen_at_slot, policy_version) VALUES(?,?,?,?,?,?,?,?)`,
		frozen.ProposalID, frozen.Version, participantsJSON, groupsJSON,
		frozen.AckVersionUpper, frozen.SnapshotDigest, frozen.FrozenAtSlot,
		frozen.PolicyVersion); err != nil {
		return nil, apperr.Wrap(apperr.StorageFailure, "insert frozen participation", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE proposals SET state=?, state_version=state_version+1
		WHERE id=? AND state=?`, model.StatePendingActivation, proposal.ID, model.StatePreinstalling)
	if err != nil {
		return nil, apperr.Wrap(apperr.StorageFailure, "advance proposal after freeze", err)
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return nil, apperr.New(apperr.IllegalTransition, "proposal cannot enter pending activation")
	}
	return frozen, nil
}
