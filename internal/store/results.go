package store

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
	"geo-link-key-rotation-control/internal/rotation"
)

func scanResult(row proposalScanner) (model.EpochResult, error) {
	var result model.EpochResult
	var devicesJSON, published string
	err := row.Scan(&result.Epoch, &result.ProposalID, &result.FinalState,
		&result.ProposalDigest, &result.PolicyVersion, &result.FrozenDigest,
		&devicesJSON, &result.Reason, &result.ResultDigest, &published)
	if err != nil {
		return result, err
	}
	if err := decodeJSON(devicesJSON, &result.Devices); err != nil {
		return result, err
	}
	result.PublishedAt, err = parseTime(published)
	return result, err
}

const resultColumns = `epoch, proposal_id, final_state, proposal_digest,
	policy_version, frozen_digest, devices_json, reason, result_digest, published_at`

func normalizeConclusions(devices []model.DeviceConclusion) []model.DeviceConclusion {
	copyDevices := append([]model.DeviceConclusion(nil), devices...)
	sort.Slice(copyDevices, func(i, j int) bool {
		if copyDevices[i].GroupName == copyDevices[j].GroupName {
			return copyDevices[i].DeviceID < copyDevices[j].DeviceID
		}
		return copyDevices[i].GroupName < copyDevices[j].GroupName
	})
	return copyDevices
}

func resultContentDigest(result model.EpochResult) (string, error) {
	content := struct {
		Epoch          int64                    `json:"epoch"`
		ProposalID     string                   `json:"proposal_id"`
		FinalState     model.RotationState      `json:"final_state"`
		ProposalDigest string                   `json:"proposal_digest"`
		PolicyVersion  string                   `json:"policy_version"`
		FrozenDigest   string                   `json:"frozen_digest"`
		Devices        []model.DeviceConclusion `json:"devices"`
		Reason         string                   `json:"reason"`
	}{result.Epoch, result.ProposalID, result.FinalState, result.ProposalDigest,
		result.PolicyVersion, result.FrozenDigest, normalizeConclusions(result.Devices), result.Reason}
	return model.DigestJSON(content)
}

// Finalize atomically performs the terminal transition and immutable publication.
func (s *Store) Finalize(ctx context.Context, proposalID string, finalState model.RotationState, frozenDigest string, devices []model.DeviceConclusion, reason string, now time.Time) (model.EpochResult, bool, error) {
	var published model.EpochResult
	var replay bool
	err := s.RunTransaction(ctx, "result.publish", func(tx *sql.Tx) error {
		proposal, err := scanProposal(tx.QueryRowContext(ctx, "SELECT "+proposalColumns+" FROM proposals WHERE id=?", proposalID))
		if errors.Is(err, sql.ErrNoRows) {
			return apperr.New(apperr.NotFound, "rotation proposal not found")
		}
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "read proposal for result", err)
		}
		candidate := model.EpochResult{Epoch: proposal.TargetEpoch, ProposalID: proposal.ID,
			FinalState: finalState, ProposalDigest: proposal.PayloadDigest,
			PolicyVersion: proposal.PolicyVersion, FrozenDigest: frozenDigest,
			Devices: normalizeConclusions(devices), Reason: reason, PublishedAt: now.UTC()}
		candidate.ResultDigest, err = resultContentDigest(candidate)
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "digest epoch result", err)
		}
		existing, err := scanResult(tx.QueryRowContext(ctx, "SELECT "+resultColumns+" FROM epoch_results WHERE epoch=? OR proposal_id=?", proposal.TargetEpoch, proposal.ID))
		if err == nil {
			if existing.ResultDigest != candidate.ResultDigest || existing.ProposalID != proposal.ID {
				return apperr.New(apperr.ResultConflict, "epoch already has different immutable result")
			}
			published, replay = existing, true
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return apperr.Wrap(apperr.StorageFailure, "check existing epoch result", err)
		}
		if finalState != model.StateActivated && finalState != model.StateRolledBack && finalState != model.StateTerminated {
			return apperr.New(apperr.IllegalTransition, "result state must be terminal")
		}
		if err := rotation.ValidateTransition(proposal.State, finalState); err != nil {
			return err
		}
		devicesJSON, err := encodeJSON(candidate.Devices)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO epoch_results(
			epoch, proposal_id, final_state, proposal_digest, policy_version,
			frozen_digest, devices_json, reason, result_digest, published_at)
			VALUES(?,?,?,?,?,?,?,?,?,?)`, candidate.Epoch, candidate.ProposalID,
			candidate.FinalState, candidate.ProposalDigest, candidate.PolicyVersion,
			candidate.FrozenDigest, devicesJSON, candidate.Reason,
			candidate.ResultDigest, timeString(candidate.PublishedAt))
		if err != nil {
			return apperr.Wrap(apperr.ResultConflict, "publish unique epoch result", err)
		}
		update, err := tx.ExecContext(ctx, `UPDATE proposals SET state=?, state_version=state_version+1,
			last_error='' WHERE id=? AND state_version=?`, finalState, proposal.ID, proposal.StateVersion)
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "commit terminal proposal state", err)
		}
		affected, _ := update.RowsAffected()
		if affected != 1 {
			return apperr.New(apperr.OptimisticConflict, "terminal state update lost race")
		}
		if _, err := tx.ExecContext(ctx, `UPDATE activation_leases SET status=?, updated_at=?
			WHERE proposal_id=?`, model.LeaseCompleted, timeString(now), proposal.ID); err != nil {
			return apperr.Wrap(apperr.StorageFailure, "complete activation lease", err)
		}
		published = candidate
		return nil
	})
	return published, replay, err
}

func (s *Store) GetResult(ctx context.Context, epoch int64) (model.EpochResult, error) {
	result, err := scanResult(s.db.QueryRowContext(ctx, "SELECT "+resultColumns+" FROM epoch_results WHERE epoch=?", epoch))
	if errors.Is(err, sql.ErrNoRows) {
		return result, apperr.New(apperr.ResultNotReady, "epoch result has not been published")
	}
	if err != nil {
		return result, apperr.Wrap(apperr.StorageFailure, "read epoch result", err)
	}
	digest, err := resultContentDigest(result)
	if err != nil || digest != result.ResultDigest {
		return model.EpochResult{}, apperr.New(apperr.StorageFailure, "stored result digest verification failed")
	}
	return result, nil
}
