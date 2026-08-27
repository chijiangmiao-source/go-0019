package coordinator

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
	"geo-link-key-rotation-control/internal/proposal"
	"geo-link-key-rotation-control/internal/rotation"
)

// ProposalRepository isolates proposal lifecycle persistence from coordination.
type ProposalRepository interface {
	CreateProposal(context.Context, model.ProposalInput, string, time.Time) (model.RotationProposal, bool, error)
	StartDispatch(context.Context, string) (model.RotationProposal, bool, error)
	GetProposal(context.Context, string) (model.RotationProposal, error)
	ListRecoverable(context.Context) ([]model.RotationProposal, error)
	RotationView(context.Context, string) (model.RotationView, error)
}

// AckRepository owns acknowledgement aggregation and frozen participation.
type AckRepository interface {
	RecordAcknowledgement(context.Context, model.AckInput, int64, time.Time) (model.AckOutcome, error)
	GetFrozen(context.Context, string) (*model.FrozenParticipation, error)
}

// ResultRepository owns immutable epoch publications and startup verification.
type ResultRepository interface {
	Finalize(context.Context, string, model.RotationState, string, []model.DeviceConclusion, string, time.Time) (model.EpochResult, bool, error)
	GetResult(context.Context, int64) (model.EpochResult, error)
	VerifyPublishedResults(context.Context) error
}

// DispatchRepository persists external-call intents and their retry outcomes.
type DispatchRepository interface {
	ClaimDispatchTasks(context.Context, int64, int, int) ([]model.DispatchTask, error)
	CompleteDispatchTask(context.Context, string, bool, bool, string, int64) error
	RecoverDispatchTasks(context.Context, int64) (int64, error)
	GetProposal(context.Context, string) (model.RotationProposal, error)
}

// LeaseRepository protects activation and durable rollback intent.
type LeaseRepository interface {
	AcquireActivationLease(context.Context, model.RotationProposal, string, int64, int64, time.Time) (model.ActivationLease, bool, error)
	SetLeaseStatus(context.Context, string, string, model.LeaseStatus, time.Time) error
}

type Repository interface {
	ProposalRepository
	AckRepository
	ResultRepository
	DispatchRepository
	LeaseRepository
}

type Config struct {
	HolderID              string
	ActivationConcurrency int
	LeaseTTLSlots         int64
	Dispatcher            DispatcherConfig
}

func (c Config) normalized() Config {
	if c.HolderID == "" {
		c.HolderID = "coordinator-local"
	}
	if c.ActivationConcurrency <= 0 {
		c.ActivationConcurrency = 4
	}
	if c.LeaseTTLSlots <= 0 {
		c.LeaseTTLSlots = 5
	}
	return c
}

// Service coordinates proposal validation, durable storage and external effects.
type Service struct {
	store      Repository
	validator  *proposal.Validator
	clock      rotation.Clock
	transport  DeviceTransport
	dispatcher *Dispatcher
	config     Config
	advancing  atomic.Bool
}

func New(repository Repository, validator *proposal.Validator, clock rotation.Clock, transport DeviceTransport, config Config) *Service {
	config = config.normalized()
	return &Service{store: repository, validator: validator, clock: clock,
		transport: transport, dispatcher: NewDispatcher(repository, transport, config.Dispatcher),
		config: config}
}

func (s *Service) SubmitProposal(ctx context.Context, input model.ProposalInput) (model.RotationProposal, bool, error) {
	if input.DeadlineSlot <= s.clock.Slot() {
		return model.RotationProposal{}, false, apperr.New(apperr.InvalidRequest, "deadline_slot must be in the future")
	}
	digest, err := s.validator.Validate(input)
	if err != nil {
		return model.RotationProposal{}, false, err
	}
	return s.store.CreateProposal(ctx, input, digest, s.clock.Now())
}

func (s *Service) StartDispatch(ctx context.Context, proposalID string) (model.RotationProposal, bool, error) {
	proposalRecord, replay, err := s.store.StartDispatch(ctx, proposalID)
	if err != nil {
		return proposalRecord, replay, err
	}
	for {
		processed, runErr := s.dispatcher.RunDue(ctx, s.clock.Slot())
		if runErr != nil {
			return proposalRecord, replay, runErr
		}
		if processed == 0 {
			return proposalRecord, replay, nil
		}
	}
}

func (s *Service) SubmitAcknowledgement(ctx context.Context, input model.AckInput) (model.AckOutcome, error) {
	return s.store.RecordAcknowledgement(ctx, input, s.clock.Slot(), s.clock.Now())
}

func (s *Service) Rotation(ctx context.Context, id string) (model.RotationView, error) {
	return s.store.RotationView(ctx, id)
}

func (s *Service) Result(ctx context.Context, epoch int64) (model.EpochResult, error) {
	return s.store.GetResult(ctx, epoch)
}

// Health verifies that persisted immutable results remain readable and valid.
func (s *Service) Health(ctx context.Context) error {
	return s.store.VerifyPublishedResults(ctx)
}

// Recover verifies immutable publications, restores in-flight dispatch tasks and
// immediately runs the same deterministic scan used by clock advancement.
func (s *Service) Recover(ctx context.Context) error {
	if err := s.store.VerifyPublishedResults(ctx); err != nil {
		return apperr.Wrap(apperr.StorageFailure, "verify published results during recovery", err)
	}
	if _, err := s.store.RecoverDispatchTasks(ctx, s.clock.Slot()); err != nil {
		return err
	}
	return s.Advance(ctx)
}

func operationFor(base string, participant model.Participant) string {
	seed := fmt.Sprintf("%s:%s:%s", base, participant.GroupName, participant.DeviceID)
	return base + "-" + model.DigestBytes([]byte(seed))[:16]
}
