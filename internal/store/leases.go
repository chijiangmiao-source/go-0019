package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

func scanLease(row proposalScanner) (model.ActivationLease, error) {
	var lease model.ActivationLease
	var updated string
	err := row.Scan(&lease.ProposalID, &lease.Epoch, &lease.OperationID,
		&lease.Status, &lease.Holder, &lease.ExpiresAtSlot, &lease.Attempts, &updated)
	if err != nil {
		return lease, err
	}
	lease.UpdatedAt, err = parseTime(updated)
	return lease, err
}

const leaseColumns = `proposal_id, epoch, operation_id, status, holder,
	expires_at_slot, attempts, updated_at`

// AcquireActivationLease creates or renews the one persistent operation for an epoch.
func (s *Store) AcquireActivationLease(ctx context.Context, proposal model.RotationProposal, holder string, slot, ttl int64, now time.Time) (model.ActivationLease, bool, error) {
	var lease model.ActivationLease
	var resumed bool
	err := s.RunTransaction(ctx, "lease.acquire", func(tx *sql.Tx) error {
		existing, err := scanLease(tx.QueryRowContext(ctx, "SELECT "+leaseColumns+" FROM activation_leases WHERE proposal_id=?", proposal.ID))
		if err == nil {
			if existing.Status == model.LeaseCompleted {
				lease, resumed = existing, true
				return nil
			}
			if existing.Holder != holder && existing.ExpiresAtSlot > slot {
				return apperr.New(apperr.LeaseBusy, "activation lease is held by another coordinator")
			}
			result, err := tx.ExecContext(ctx, `UPDATE activation_leases SET holder=?,
				expires_at_slot=?, attempts=attempts+1, updated_at=?
				WHERE proposal_id=? AND attempts=?`, holder, slot+ttl, timeString(now),
				proposal.ID, existing.Attempts)
			if err != nil {
				return apperr.Wrap(apperr.StorageFailure, "renew activation lease", err)
			}
			affected, _ := result.RowsAffected()
			if affected != 1 {
				return apperr.New(apperr.OptimisticConflict, "activation lease changed")
			}
			existing.Holder, existing.ExpiresAtSlot = holder, slot+ttl
			existing.Attempts++
			existing.UpdatedAt = now.UTC()
			lease, resumed = existing, true
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return apperr.Wrap(apperr.StorageFailure, "read activation lease", err)
		}
		lease = model.ActivationLease{ProposalID: proposal.ID, Epoch: proposal.TargetEpoch,
			OperationID: "activate-" + model.DigestBytes([]byte(proposal.ID))[:24],
			Status:      model.LeaseActivating, Holder: holder, ExpiresAtSlot: slot + ttl,
			Attempts: 1, UpdatedAt: now.UTC()}
		_, err = tx.ExecContext(ctx, `INSERT INTO activation_leases(
			proposal_id, epoch, operation_id, status, holder, expires_at_slot, attempts, updated_at)
			VALUES(?,?,?,?,?,?,?,?)`, lease.ProposalID, lease.Epoch, lease.OperationID,
			lease.Status, lease.Holder, lease.ExpiresAtSlot, lease.Attempts, timeString(lease.UpdatedAt))
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "create activation lease", err)
		}
		return nil
	})
	return lease, resumed, err
}

func (s *Store) SetLeaseStatus(ctx context.Context, proposalID, operationID string, status model.LeaseStatus, now time.Time) error {
	if status != model.LeaseActivating && status != model.LeaseRollingBack && status != model.LeaseCompleted {
		return apperr.New(apperr.InvalidRequest, "invalid activation lease status")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE activation_leases SET status=?, updated_at=?
		WHERE proposal_id=? AND operation_id=?`, status, timeString(now), proposalID, operationID)
	if err != nil {
		return apperr.Wrap(apperr.StorageFailure, "update activation lease status", err)
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return apperr.New(apperr.NotFound, "activation lease not found")
	}
	return nil
}
