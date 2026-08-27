package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func scanAck(row proposalScanner) (model.DeviceAcknowledgement, error) {
	var ack model.DeviceAcknowledgement
	var late, counted int
	var created string
	err := row.Scan(&ack.ID, &ack.ProposalID, &ack.DeviceID, &ack.GroupName,
		&ack.Epoch, &ack.IdempotencyToken, &ack.Stage, &ack.AcceptedActivationSlot,
		&ack.PayloadDigest, &late, &counted, &created)
	if err != nil {
		return ack, err
	}
	ack.Late, ack.Counted = late != 0, counted != 0
	ack.CreatedAt, err = parseTime(created)
	return ack, err
}

const ackColumns = `id, proposal_id, device_id, group_name, epoch,
	idempotency_token, stage, accepted_activation_slot, payload_digest,
	late, counted, created_at`

func scanAggregate(row proposalScanner) (model.ThresholdAggregate, error) {
	var aggregate model.ThresholdAggregate
	var countsJSON, updated string
	err := row.Scan(&aggregate.ProposalID, &aggregate.Version, &countsJSON,
		&aggregate.QualifiedGroups, &aggregate.PolicyVersion, &updated)
	if err != nil {
		return aggregate, err
	}
	if err := decodeJSON(countsJSON, &aggregate.QualifiedCounts); err != nil {
		return aggregate, err
	}
	aggregate.UpdatedAt, err = parseTime(updated)
	return aggregate, err
}

func getAggregate(ctx context.Context, q queryRower, proposalID string) (model.ThresholdAggregate, error) {
	aggregate, err := scanAggregate(q.QueryRowContext(ctx, `SELECT proposal_id, version,
		counts_json, qualified_groups, policy_version, updated_at
		FROM threshold_aggregates WHERE proposal_id=?`, proposalID))
	if errors.Is(err, sql.ErrNoRows) {
		return aggregate, apperr.New(apperr.NotFound, "threshold aggregate not found")
	}
	if err != nil {
		return aggregate, apperr.Wrap(apperr.StorageFailure, "read threshold aggregate", err)
	}
	return aggregate, nil
}

func (s *Store) GetAggregate(ctx context.Context, proposalID string) (model.ThresholdAggregate, error) {
	return getAggregate(ctx, s.db, proposalID)
}

func acknowledgementsEqual(existing model.DeviceAcknowledgement, input model.AckInput) bool {
	return existing.ProposalID == input.ProposalID && existing.DeviceID == input.DeviceID &&
		existing.GroupName == input.GroupName && existing.Epoch == input.Epoch &&
		existing.IdempotencyToken == input.IdempotencyToken && existing.Stage == input.Stage &&
		existing.AcceptedActivationSlot == input.AcceptedActivationSlot &&
		existing.PayloadDigest == input.PayloadDigest
}

func validateAckInput(proposal model.RotationProposal, input model.AckInput) error {
	if input.DeviceID == "" || input.GroupName == "" || input.IdempotencyToken == "" || input.PayloadDigest == "" {
		return apperr.New(apperr.InvalidRequest, "device, group, token and payload digest are required")
	}
	if input.Stage.Order() == 0 {
		return apperr.New(apperr.InvalidRequest, "unknown acknowledgement stage")
	}
	if input.Epoch != proposal.TargetEpoch {
		return apperr.New(apperr.InvalidRequest, "acknowledgement epoch does not match proposal")
	}
	if input.AcceptedActivationSlot != proposal.ActivationSlot {
		return apperr.New(apperr.InvalidRequest, "accepted activation slot does not match proposal")
	}
	if _, member := proposal.FindGroup(input.GroupName, input.DeviceID); !member {
		return apperr.New(apperr.InvalidRequest, "device is not a member of the proposal group")
	}
	if proposal.State == model.StateProposed {
		return apperr.New(apperr.IllegalTransition, "dispatch must start before acknowledgements")
	}
	return nil
}

// RecordAcknowledgement commits deduplication, ordered counting, optimistic
// aggregate update and first threshold freeze in one SQLite transaction.
func (s *Store) RecordAcknowledgement(ctx context.Context, input model.AckInput, slot int64, now time.Time) (model.AckOutcome, error) {
	var outcome model.AckOutcome
	err := s.RunTransaction(ctx, "ack.record", func(tx *sql.Tx) error {
		proposal, err := scanProposal(tx.QueryRowContext(ctx, "SELECT "+proposalColumns+" FROM proposals WHERE id=?", input.ProposalID))
		if errors.Is(err, sql.ErrNoRows) {
			return apperr.New(apperr.NotFound, "rotation proposal not found")
		}
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "read proposal for acknowledgement", err)
		}
		if err := validateAckInput(proposal, input); err != nil {
			return err
		}

		existing, err := scanAck(tx.QueryRowContext(ctx, "SELECT "+ackColumns+` FROM device_acknowledgements
			WHERE device_id=? AND epoch=? AND idempotency_token=?`, input.DeviceID, input.Epoch, input.IdempotencyToken))
		if err == nil {
			if !acknowledgementsEqual(existing, input) {
				return apperr.New(apperr.IdempotencyConflict, "acknowledgement token has different content")
			}
			aggregate, err := getAggregate(ctx, tx, proposal.ID)
			if err != nil {
				return err
			}
			frozen, err := getFrozenOptional(ctx, tx, proposal.ID)
			if err != nil {
				return err
			}
			outcome = model.AckOutcome{Acknowledgement: existing, Counted: false,
				Late: existing.Late, Aggregate: aggregate, Frozen: frozen,
				NoticeCode: string(apperr.DuplicateNotCounted)}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return apperr.Wrap(apperr.StorageFailure, "check acknowledgement idempotency", err)
		}

		frozen, err := getFrozenOptional(ctx, tx, proposal.ID)
		if err != nil {
			return err
		}
		late := slot >= proposal.DeadlineSlot || frozen != nil || proposal.State.Terminal()
		if input.Stage.Order() > 1 {
			previous := model.AckPreinstalled
			if input.Stage == model.AckSlotAccepted {
				previous = model.AckValidated
			}
			var previousCount int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM device_acknowledgements
				WHERE proposal_id=? AND device_id=? AND stage=?`, proposal.ID, input.DeviceID, previous).Scan(&previousCount); err != nil {
				return apperr.Wrap(apperr.StorageFailure, "check acknowledgement stage order", err)
			}
			if previousCount == 0 {
				return apperr.New(apperr.StageOrder, fmt.Sprintf("%s acknowledgement is required first", previous))
			}
		}
		var sameStage int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM device_acknowledgements
			WHERE proposal_id=? AND device_id=? AND stage=? AND counted=1`, proposal.ID, input.DeviceID, input.Stage).Scan(&sameStage); err != nil {
			return apperr.Wrap(apperr.StorageFailure, "check duplicate device stage", err)
		}
		counted := !late && sameStage == 0
		aggregate, err := getAggregate(ctx, tx, proposal.ID)
		if err != nil {
			return err
		}
		if counted && aggregate.Version != input.ExpectedAggregate {
			return apperr.New(apperr.OptimisticConflict, fmt.Sprintf("aggregate is version %d", aggregate.Version))
		}

		result, err := tx.ExecContext(ctx, `INSERT INTO device_acknowledgements(
			proposal_id, device_id, group_name, epoch, idempotency_token, stage,
			accepted_activation_slot, payload_digest, late, counted, created_at)
			VALUES(?,?,?,?,?,?,?,?,?,?,?)`, proposal.ID, input.DeviceID, input.GroupName,
			input.Epoch, input.IdempotencyToken, input.Stage, input.AcceptedActivationSlot,
			input.PayloadDigest, boolInt(late), boolInt(counted), timeString(now))
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "insert acknowledgement", err)
		}
		ackID, _ := result.LastInsertId()
		ack := model.DeviceAcknowledgement{ID: ackID, ProposalID: proposal.ID,
			DeviceID: input.DeviceID, GroupName: input.GroupName, Epoch: input.Epoch,
			IdempotencyToken: input.IdempotencyToken, Stage: input.Stage,
			AcceptedActivationSlot: input.AcceptedActivationSlot, PayloadDigest: input.PayloadDigest,
			Late: late, Counted: counted, CreatedAt: now.UTC()}

		if counted {
			aggregate, err = recomputeAggregate(ctx, tx, proposal, aggregate, now)
			if err != nil {
				return err
			}
			if aggregate.QualifiedGroups >= proposal.Policy.MinQualifiedGroups {
				frozen, err = freezeParticipation(ctx, tx, proposal, aggregate, slot)
				if err != nil {
					return err
				}
			}
		}
		notice := ""
		if late {
			notice = string(apperr.LateAck)
		} else if !counted {
			notice = string(apperr.DuplicateNotCounted)
		}
		outcome = model.AckOutcome{Acknowledgement: ack, Counted: counted,
			Late: late, Aggregate: aggregate, Frozen: frozen, NoticeCode: notice}
		return nil
	})
	return outcome, err
}

func recomputeAggregate(ctx context.Context, tx *sql.Tx, proposal model.RotationProposal, current model.ThresholdAggregate, now time.Time) (model.ThresholdAggregate, error) {
	counts := make(map[string]int, len(proposal.Groups))
	rows, err := tx.QueryContext(ctx, `SELECT group_name, COUNT(*) FROM (
		SELECT group_name, device_id FROM device_acknowledgements
		WHERE proposal_id=? AND counted=1 AND accepted_activation_slot=?
		GROUP BY group_name, device_id HAVING COUNT(DISTINCT stage)=3
	) GROUP BY group_name`, proposal.ID, proposal.ActivationSlot)
	if err != nil {
		return current, apperr.Wrap(apperr.StorageFailure, "recompute threshold counts", err)
	}
	defer rows.Close()
	for rows.Next() {
		var group string
		var count int
		if err := rows.Scan(&group, &count); err != nil {
			return current, apperr.Wrap(apperr.StorageFailure, "scan threshold count", err)
		}
		counts[group] = count
	}
	if err := rows.Err(); err != nil {
		return current, apperr.Wrap(apperr.StorageFailure, "iterate threshold counts", err)
	}
	qualifiedGroups := 0
	for _, count := range counts {
		if count >= proposal.Policy.MinDevicesPerGroup {
			qualifiedGroups++
		}
	}
	countsJSON, err := encodeJSON(counts)
	if err != nil {
		return current, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE threshold_aggregates SET version=version+1,
		counts_json=?, qualified_groups=?, updated_at=? WHERE proposal_id=? AND version=?`,
		countsJSON, qualifiedGroups, timeString(now), proposal.ID, current.Version)
	if err != nil {
		return current, apperr.Wrap(apperr.StorageFailure, "update threshold aggregate", err)
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return current, apperr.New(apperr.OptimisticConflict, "aggregate update lost race")
	}
	current.Version++
	current.QualifiedCounts = counts
	current.QualifiedGroups = qualifiedGroups
	current.UpdatedAt = now.UTC()
	return current, nil
}
