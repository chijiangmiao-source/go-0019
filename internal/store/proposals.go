package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

type proposalScanner interface {
	Scan(...any) error
}

func scanProposal(row proposalScanner) (model.RotationProposal, error) {
	var proposal model.RotationProposal
	var groupsJSON, policyJSON, created string
	err := row.Scan(
		&proposal.ID, &proposal.IdempotencyKey, &proposal.TargetEpoch,
		&groupsJSON, &proposal.DeadlineSlot, &proposal.ActivationSlot,
		&proposal.SignatureVersion, &proposal.CanonicalVersion, &proposal.PolicyVersion,
		&policyJSON, &proposal.PayloadDigest, &proposal.Signature, &proposal.State,
		&proposal.StateVersion, &created, &proposal.LastRecoverableErr,
	)
	if err != nil {
		return model.RotationProposal{}, err
	}
	if err := decodeJSON(groupsJSON, &proposal.Groups); err != nil {
		return model.RotationProposal{}, err
	}
	if err := decodeJSON(policyJSON, &proposal.Policy); err != nil {
		return model.RotationProposal{}, err
	}
	proposal.CreatedAt, err = parseTime(created)
	return proposal, err
}

const proposalColumns = `id, idempotency_key, target_epoch, groups_json,
	deadline_slot, activation_slot, signature_version, canonical_version,
	policy_version, policy_json, payload_digest, signature, state,
	state_version, created_at, last_error`

// CreateProposal atomically applies epoch/idempotency rules and creates aggregate state.
func (s *Store) CreateProposal(ctx context.Context, input model.ProposalInput, digest string, now time.Time) (model.RotationProposal, bool, error) {
	var created model.RotationProposal
	var replay bool
	err := s.RunTransaction(ctx, "proposal.create", func(tx *sql.Tx) error {
		existing, err := scanProposal(tx.QueryRowContext(ctx, "SELECT "+proposalColumns+" FROM proposals WHERE idempotency_key = ?", input.IdempotencyKey))
		if err == nil {
			if existing.PayloadDigest != digest || existing.TargetEpoch != input.TargetEpoch {
				return apperr.New(apperr.IdempotencyConflict, "idempotency key is already bound to different proposal content")
			}
			created, replay = existing, true
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return apperr.Wrap(apperr.StorageFailure, "read proposal idempotency key", err)
		}

		var highest sql.NullInt64
		if err := tx.QueryRowContext(ctx, `SELECT MAX(target_epoch) FROM proposals
			WHERE state = ? OR target_epoch IN (SELECT epoch FROM epoch_results)`, model.StateActivated).Scan(&highest); err != nil {
			return apperr.Wrap(apperr.StorageFailure, "read highest final epoch", err)
		}
		if highest.Valid && input.TargetEpoch <= highest.Int64 {
			return apperr.New(apperr.EpochRegression, fmt.Sprintf("epoch %d is not above finalized epoch %d", input.TargetEpoch, highest.Int64))
		}
		var sameEpochID, sameEpochDigest string
		err = tx.QueryRowContext(ctx, "SELECT id, payload_digest FROM proposals WHERE target_epoch = ?", input.TargetEpoch).Scan(&sameEpochID, &sameEpochDigest)
		if err == nil {
			return apperr.New(apperr.EpochConflict, "target epoch is already reserved by another proposal")
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return apperr.Wrap(apperr.StorageFailure, "check target epoch", err)
		}

		groupsJSON, err := encodeJSON(input.Groups)
		if err != nil {
			return err
		}
		policyJSON, err := encodeJSON(input.Policy)
		if err != nil {
			return err
		}
		idSeed := model.DigestBytes([]byte(input.IdempotencyKey + ":" + digest))
		idBytes, _ := hex.DecodeString(idSeed[:24])
		created = model.RotationProposal{
			ID: "rot-" + hex.EncodeToString(idBytes), IdempotencyKey: input.IdempotencyKey,
			TargetEpoch: input.TargetEpoch, Groups: input.Groups, DeadlineSlot: input.DeadlineSlot,
			ActivationSlot: input.ActivationSlot, SignatureVersion: input.SignatureVersion,
			CanonicalVersion: input.CanonicalVersion, PolicyVersion: input.PolicyVersion,
			Policy: input.Policy, PayloadDigest: digest, Signature: input.Signature,
			State: model.StateProposed, StateVersion: 1, CreatedAt: now.UTC(),
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO proposals(
			id, idempotency_key, target_epoch, groups_json, deadline_slot, activation_slot,
			signature_version, canonical_version, policy_version, policy_json, payload_digest,
			signature, state, state_version, created_at, last_error)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, created.ID, created.IdempotencyKey,
			created.TargetEpoch, groupsJSON, created.DeadlineSlot, created.ActivationSlot,
			created.SignatureVersion, created.CanonicalVersion, created.PolicyVersion,
			policyJSON, created.PayloadDigest, created.Signature, created.State,
			created.StateVersion, timeString(created.CreatedAt), "")
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "insert proposal", err)
		}
		counts, _ := encodeJSON(map[string]int{})
		_, err = tx.ExecContext(ctx, `INSERT INTO threshold_aggregates
			(proposal_id, version, counts_json, qualified_groups, policy_version, updated_at)
			VALUES(?,0,?,0,?,?)`, created.ID, counts, created.PolicyVersion, timeString(now))
		if err != nil {
			return apperr.Wrap(apperr.StorageFailure, "insert initial aggregate", err)
		}
		return nil
	})
	return created, replay, err
}

func (s *Store) GetProposal(ctx context.Context, id string) (model.RotationProposal, error) {
	proposal, err := scanProposal(s.db.QueryRowContext(ctx, "SELECT "+proposalColumns+" FROM proposals WHERE id = ?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return model.RotationProposal{}, apperr.New(apperr.NotFound, "rotation proposal not found")
	}
	if err != nil {
		return model.RotationProposal{}, apperr.Wrap(apperr.StorageFailure, "read proposal", err)
	}
	return proposal, nil
}

func (s *Store) ListRecoverable(ctx context.Context) ([]model.RotationProposal, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+proposalColumns+" FROM proposals WHERE state IN (?,?,?) ORDER BY target_epoch", model.StateProposed, model.StatePreinstalling, model.StatePendingActivation)
	if err != nil {
		return nil, apperr.Wrap(apperr.StorageFailure, "list recoverable proposals", err)
	}
	defer rows.Close()
	var proposals []model.RotationProposal
	for rows.Next() {
		proposal, err := scanProposal(rows)
		if err != nil {
			return nil, apperr.Wrap(apperr.StorageFailure, "scan recoverable proposal", err)
		}
		proposals = append(proposals, proposal)
	}
	return proposals, rows.Err()
}
