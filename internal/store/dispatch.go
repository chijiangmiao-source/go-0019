package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
	"geo-link-key-rotation-control/internal/rotation"
)

const dispatchColumns = `id, proposal_id, group_name, device_id, shard_reference,
	stage, operation_id, attempts, next_retry_slot, last_error_code, status`

func scanDispatch(row proposalScanner) (model.DispatchTask, error) {
	var task model.DispatchTask
	err := row.Scan(&task.ID, &task.ProposalID, &task.GroupName, &task.DeviceID,
		&task.ShardReference, &task.Stage, &task.OperationID, &task.Attempts,
		&task.NextRetrySlot, &task.LastErrorCode, &task.Status)
	return task, err
}

// StartDispatch creates one durable task per proposed device and transitions once.
func (s *Store) StartDispatch(ctx context.Context, proposalID string) (model.RotationProposal, bool, error) {
	var proposal model.RotationProposal
	var replay bool
	err := s.RunTransaction(ctx, "dispatch.start", func(tx *sql.Tx) error {
		var err error
		proposal, err = scanProposal(tx.QueryRowContext(ctx, "SELECT "+proposalColumns+" FROM proposals WHERE id=?", proposalID))
		if errors.Is(err, sql.ErrNoRows) {
			return apperr.New(apperr.NotFound, "rotation proposal not found")
		}
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "read proposal for dispatch", err)
		}
		if proposal.State != model.StateProposed {
			if proposal.State == model.StatePreinstalling || proposal.State == model.StatePendingActivation || proposal.State.Terminal() {
				replay = true
				return nil
			}
			return apperr.New(apperr.IllegalTransition, "proposal cannot start dispatch")
		}
		if err := rotation.ValidateTransition(proposal.State, model.StatePreinstalling); err != nil {
			return err
		}
		for _, group := range proposal.Groups {
			for _, device := range group.Devices {
				operationID := "preinstall-" + model.DigestBytes([]byte(proposal.ID + "\x00" + group.Name + "\x00" + device))[:24]
				_, err := tx.ExecContext(ctx, `INSERT INTO dispatch_tasks(
					proposal_id, group_name, device_id, shard_reference, stage, operation_id,
					attempts, next_retry_slot, last_error_code, status)
					VALUES(?,?,?,?,?,?,0,0,'',?)`, proposal.ID, group.Name, device,
					group.ShardReference, "PREINSTALL", operationID, model.DispatchPending)
				if err != nil {
					return apperr.Wrap(apperr.StorageFailure, "create durable dispatch task", err)
				}
			}
		}
		result, err := tx.ExecContext(ctx, `UPDATE proposals SET state=?, state_version=state_version+1
			WHERE id=? AND state_version=?`, model.StatePreinstalling, proposal.ID, proposal.StateVersion)
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "enter preinstalling state", err)
		}
		affected, _ := result.RowsAffected()
		if affected != 1 {
			return apperr.New(apperr.OptimisticConflict, "proposal dispatch state changed")
		}
		proposal.State = model.StatePreinstalling
		proposal.StateVersion++
		return nil
	})
	return proposal, replay, err
}

// ClaimDispatchTasks changes durable intent to RUNNING before external calls.
func (s *Store) ClaimDispatchTasks(ctx context.Context, slot int64, limit, maxAttempts int) ([]model.DispatchTask, error) {
	if limit <= 0 {
		return nil, nil
	}
	var claimed []model.DispatchTask
	err := s.RunTransaction(ctx, "dispatch.claim", func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT `+dispatchColumns+` FROM dispatch_tasks
			WHERE status IN (?,?) AND next_retry_slot<=? AND attempts<?
			ORDER BY id LIMIT ?`, model.DispatchPending, model.DispatchRetry, slot, maxAttempts, limit)
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "list due dispatch tasks", err)
		}
		for rows.Next() {
			task, err := scanDispatch(rows)
			if err != nil {
				rows.Close()
				return apperr.Wrap(apperr.StorageFailure, "scan due dispatch task", err)
			}
			claimed = append(claimed, task)
		}
		if err := rows.Close(); err != nil {
			return apperr.Wrap(apperr.StorageFailure, "close dispatch task rows", err)
		}
		for index := range claimed {
			result, err := tx.ExecContext(ctx, `UPDATE dispatch_tasks SET status=?, attempts=attempts+1
				WHERE id=? AND status IN (?,?)`, model.DispatchRunning, claimed[index].ID,
				model.DispatchPending, model.DispatchRetry)
			if err != nil {
				return apperr.Wrap(apperr.StorageFailure, "claim dispatch task", err)
			}
			affected, _ := result.RowsAffected()
			if affected != 1 {
				return apperr.New(apperr.OptimisticConflict, "dispatch task was claimed concurrently")
			}
			claimed[index].Status = model.DispatchRunning
			claimed[index].Attempts++
		}
		return nil
	})
	return claimed, err
}

// CompleteDispatchTask records outcome by the persisted operation identifier.
func (s *Store) CompleteDispatchTask(ctx context.Context, operationID string, success, permanent bool, errorCode string, nextRetrySlot int64) error {
	status := model.DispatchRetry
	if success {
		status = model.DispatchSucceeded
	} else if permanent {
		status = model.DispatchRejected
	}
	result, err := s.db.ExecContext(ctx, `UPDATE dispatch_tasks SET status=?, last_error_code=?,
		next_retry_slot=? WHERE operation_id=? AND status=?`, status, errorCode,
		nextRetrySlot, operationID, model.DispatchRunning)
	if err != nil {
		return apperr.Wrap(apperr.StorageFailure, "complete dispatch task", err)
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return apperr.New(apperr.OptimisticConflict, "dispatch operation is not running")
	}
	return nil
}

// RecoverDispatchTasks makes in-flight intents retryable with the same operation IDs.
func (s *Store) RecoverDispatchTasks(ctx context.Context, slot int64) (int64, error) {
	result, err := s.db.ExecContext(ctx, `UPDATE dispatch_tasks SET status=?, next_retry_slot=?
		WHERE status=?`, model.DispatchRetry, slot, model.DispatchRunning)
	if err != nil {
		return 0, apperr.Wrap(apperr.StorageFailure, "recover running dispatch tasks", err)
	}
	count, _ := result.RowsAffected()
	return count, nil
}

func (s *Store) DispatchProgress(ctx context.Context, proposalID string) (model.DispatchProgress, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM dispatch_tasks
		WHERE proposal_id=? GROUP BY status`, proposalID)
	if err != nil {
		return model.DispatchProgress{}, apperr.Wrap(apperr.StorageFailure, "read dispatch progress", err)
	}
	defer rows.Close()
	var progress model.DispatchProgress
	for rows.Next() {
		var status model.DispatchStatus
		var count int
		if err := rows.Scan(&status, &count); err != nil {
			return progress, apperr.Wrap(apperr.StorageFailure, "scan dispatch progress", err)
		}
		switch status {
		case model.DispatchPending:
			progress.Pending = count
		case model.DispatchRunning:
			progress.Running = count
		case model.DispatchRetry:
			progress.Retrying = count
		case model.DispatchSucceeded:
			progress.Succeeded = count
		case model.DispatchRejected:
			progress.Rejected = count
		default:
			return progress, apperr.New(apperr.StorageFailure, fmt.Sprintf("unknown dispatch status %q", status))
		}
	}
	return progress, rows.Err()
}
