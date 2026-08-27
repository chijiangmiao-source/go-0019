package coordinator

import (
	"context"
	"errors"
	"sync"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

// Advance runs retries, deadline decisions and activation decisions for one slot.
// Concurrent/repeated calls are safe; one process scan is coalesced and DB guards
// protect multiple processes.
func (s *Service) Advance(ctx context.Context) error {
	if !s.advancing.CompareAndSwap(false, true) {
		return nil
	}
	defer s.advancing.Store(false)
	slot := s.clock.Slot()
	for {
		processed, err := s.dispatcher.RunDue(ctx, slot)
		if err != nil {
			return err
		}
		if processed == 0 {
			break
		}
	}
	proposals, err := s.store.ListRecoverable(ctx)
	if err != nil {
		return err
	}
	for _, proposal := range proposals {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		switch proposal.State {
		case model.StateProposed, model.StatePreinstalling:
			if slot >= proposal.DeadlineSlot {
				if _, _, err := s.store.Finalize(ctx, proposal.ID, model.StateRolledBack,
					"", nil, "THRESHOLD_NOT_MET_BY_DEADLINE", s.clock.Now()); err != nil {
					return err
				}
			}
		case model.StatePendingActivation:
			if slot >= proposal.ActivationSlot {
				if err := s.activateOrRollback(ctx, proposal); err != nil && !apperr.IsCode(err, apperr.LeaseBusy) {
					return err
				}
			}
		}
	}
	return nil
}

type deviceEffect struct {
	participant model.Participant
	err         error
}

func (s *Service) runEffects(ctx context.Context, participants []model.Participant, invoke func(context.Context, model.Participant) error) []deviceEffect {
	limit := s.config.ActivationConcurrency
	semaphore := make(chan struct{}, limit)
	results := make(chan deviceEffect, len(participants))
	var group sync.WaitGroup
	for _, participant := range participants {
		participant := participant
		group.Add(1)
		go func() {
			defer group.Done()
			select {
			case semaphore <- struct{}{}:
				defer func() { <-semaphore }()
			case <-ctx.Done():
				results <- deviceEffect{participant: participant, err: ctx.Err()}
				return
			}
			results <- deviceEffect{participant: participant, err: invoke(context.Background(), participant)}
		}()
	}
	group.Wait()
	close(results)
	effects := make([]deviceEffect, 0, len(participants))
	for effect := range results {
		effects = append(effects, effect)
	}
	return effects
}

func (s *Service) activateOrRollback(ctx context.Context, proposal model.RotationProposal) error {
	frozen, err := s.store.GetFrozen(ctx, proposal.ID)
	if err != nil {
		return err
	}
	if frozen == nil {
		return apperr.New(apperr.StorageFailure, "pending activation has no frozen participation")
	}
	lease, _, err := s.store.AcquireActivationLease(ctx, proposal, s.config.HolderID,
		s.clock.Slot(), s.config.LeaseTTLSlots, s.clock.Now())
	if err != nil {
		return err
	}
	if lease.Status == model.LeaseCompleted {
		return nil
	}
	if lease.Status == model.LeaseRollingBack {
		return s.rollbackFrozen(ctx, proposal, *frozen, lease)
	}
	effects := s.runEffects(ctx, frozen.Participants, func(callCtx context.Context, participant model.Participant) error {
		return s.transport.Activate(callCtx, participant.DeviceID, proposal.TargetEpoch,
			proposal.ActivationSlot, operationFor(lease.OperationID, participant))
	})
	failed := false
	conclusions := make([]model.DeviceConclusion, 0, len(effects))
	for _, effect := range effects {
		conclusion := model.DeviceConclusion{GroupName: effect.participant.GroupName,
			DeviceID: effect.participant.DeviceID, Activated: effect.err == nil}
		if effect.err != nil {
			failed = true
			var transportErr *TransportError
			if errors.As(effect.err, &transportErr) {
				conclusion.ErrorCode = string(transportErr.Code)
			} else {
				conclusion.ErrorCode = string(apperr.DeviceUnreachable)
			}
		}
		conclusions = append(conclusions, conclusion)
	}
	if !failed {
		_, _, err := s.store.Finalize(ctx, proposal.ID, model.StateActivated,
			frozen.SnapshotDigest, conclusions, "FROZEN_PARTICIPATION_ACTIVATED", s.clock.Now())
		return err
	}
	if err := s.store.SetLeaseStatus(ctx, proposal.ID, lease.OperationID, model.LeaseRollingBack, s.clock.Now()); err != nil {
		return err
	}
	lease.Status = model.LeaseRollingBack
	return s.rollbackFrozen(ctx, proposal, *frozen, lease)
}

func (s *Service) rollbackFrozen(ctx context.Context, proposal model.RotationProposal, frozen model.FrozenParticipation, lease model.ActivationLease) error {
	effects := s.runEffects(ctx, frozen.Participants, func(callCtx context.Context, participant model.Participant) error {
		return s.transport.Rollback(callCtx, participant.DeviceID, proposal.TargetEpoch,
			operationFor(lease.OperationID+":rollback", participant))
	})
	conclusions := make([]model.DeviceConclusion, 0, len(effects))
	var retryable error
	for _, effect := range effects {
		conclusion := model.DeviceConclusion{GroupName: effect.participant.GroupName,
			DeviceID: effect.participant.DeviceID, RolledBack: effect.err == nil}
		if effect.err != nil {
			conclusion.ErrorCode = string(apperr.DeviceUnreachable)
			retryable = effect.err
		}
		conclusions = append(conclusions, conclusion)
	}
	if retryable != nil {
		return apperr.Wrap(apperr.DeviceUnreachable, "rollback remains recoverable", retryable)
	}
	_, _, err := s.store.Finalize(ctx, proposal.ID, model.StateRolledBack,
		frozen.SnapshotDigest, conclusions, "ACTIVATION_FAILED_COMPENSATED", s.clock.Now())
	return err
}
