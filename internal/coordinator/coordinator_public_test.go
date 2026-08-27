package coordinator_test

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/coordinator"
	"geo-link-key-rotation-control/internal/model"
	"geo-link-key-rotation-control/internal/proposal"
	"geo-link-key-rotation-control/internal/rotation"
	"geo-link-key-rotation-control/internal/store"
)

var coordinatorDatabase atomic.Int64

type fixture struct {
	service   *coordinator.Service
	clock     *rotation.ManualClock
	transport *coordinator.MemoryTransport
	validator *proposal.Validator
	private   ed25519.PrivateKey
	store     *store.Store
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	seed := sha256.Sum256([]byte("coordinator-public-test-key"))
	privateKey := ed25519.NewKeyFromSeed(seed[:])
	verifier, err := proposal.NewEd25519V1(privateKey.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	validator := proposal.NewValidator([]proposal.SignatureVerifier{verifier})
	repository, err := store.Open(context.Background(),
		fmt.Sprintf("file:coordinator-%d?mode=memory&cache=shared", coordinatorDatabase.Add(1)), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repository.Close() })
	clock := rotation.NewManualClock(1)
	transport := coordinator.NewMemoryTransport()
	service := coordinator.New(repository, validator, clock, transport, coordinator.Config{
		HolderID: "test-holder", ActivationConcurrency: 2, LeaseTTLSlots: 1,
		Dispatcher: coordinator.DispatcherConfig{Concurrency: 2, MaxAttempts: 3,
			RetrySlots: 1, CallTimeout: time.Second},
	})
	return &fixture{service, clock, transport, validator, privateKey, repository}
}

func (f *fixture) signedInput(t *testing.T, epoch int64, key string) model.ProposalInput {
	t.Helper()
	input := model.ProposalInput{IdempotencyKey: key, TargetEpoch: epoch,
		Groups:       []model.GroupSpec{{Name: "north", ShardReference: "test://north", Devices: []string{"north-1"}}},
		DeadlineSlot: 10, ActivationSlot: 20, SignatureVersion: "ed25519-v1",
		CanonicalVersion: "canon-v1", PolicyVersion: "group-threshold-v1",
		Policy: model.ThresholdPolicy{MinDevicesPerGroup: 1, MinQualifiedGroups: 1}}
	payload, err := f.validator.CanonicalBytes(input)
	if err != nil {
		t.Fatal(err)
	}
	input.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(f.private, payload))
	return input
}

func (f *fixture) submitAndDispatch(t *testing.T, epoch int64, key string) model.RotationProposal {
	t.Helper()
	proposalRecord, _, err := f.service.SubmitProposal(context.Background(), f.signedInput(t, epoch, key))
	if err != nil {
		t.Fatal(err)
	}
	proposalRecord, _, err = f.service.StartDispatch(context.Background(), proposalRecord.ID)
	if err != nil {
		t.Fatal(err)
	}
	return proposalRecord
}

func (f *fixture) qualify(t *testing.T, proposalRecord model.RotationProposal) {
	t.Helper()
	for index, stage := range []model.AckStage{model.AckPreinstalled, model.AckValidated, model.AckSlotAccepted} {
		_, err := f.service.SubmitAcknowledgement(context.Background(), model.AckInput{
			ProposalID: proposalRecord.ID, DeviceID: "north-1", GroupName: "north",
			Epoch: proposalRecord.TargetEpoch, IdempotencyToken: fmt.Sprintf("%s-%d", proposalRecord.ID, index),
			Stage: stage, AcceptedActivationSlot: proposalRecord.ActivationSlot,
			PayloadDigest: fmt.Sprintf("payload-%d", index), ExpectedAggregate: int64(index),
		})
		if err != nil {
			t.Fatalf("qualification stage %s: %v", stage, err)
		}
	}
}

func TestDeadlineBoundaryRollsBackInsufficientProposal(t *testing.T) {
	f := newFixture(t)
	proposalRecord := f.submitAndDispatch(t, 1, "deadline")
	if !f.clock.Advance(9) {
		t.Fatal("clock advance failed")
	}
	if err := f.service.Advance(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.Result(context.Background(), 1); !apperr.IsCode(err, apperr.ResultNotReady) {
		t.Fatalf("result published before deadline: %v", err)
	}
	f.clock.Advance(10)
	if err := f.service.Advance(context.Background()); err != nil {
		t.Fatal(err)
	}
	result, err := f.service.Result(context.Background(), proposalRecord.TargetEpoch)
	if err != nil || result.FinalState != model.StateRolledBack || result.Reason != "THRESHOLD_NOT_MET_BY_DEADLINE" {
		t.Fatalf("unexpected deadline result: %+v err=%v", result, err)
	}
}

func TestFrozenSetActivatesExactlyOnceAcrossRepeatedScans(t *testing.T) {
	f := newFixture(t)
	proposalRecord := f.submitAndDispatch(t, 2, "activate")
	f.qualify(t, proposalRecord)
	f.clock.Advance(19)
	if err := f.service.Advance(context.Background()); err != nil {
		t.Fatal(err)
	}
	if f.transport.LogicalCalls("activate", "north-1") != 0 {
		t.Fatal("device activated before activation slot")
	}
	f.clock.Advance(20)
	for index := 0; index < 3; index++ {
		if err := f.service.Advance(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	result, err := f.service.Result(context.Background(), 2)
	if err != nil || result.FinalState != model.StateActivated {
		t.Fatalf("unexpected activation result: %+v err=%v", result, err)
	}
	if calls := f.transport.LogicalCalls("activate", "north-1"); calls != 1 {
		t.Fatalf("logical activation calls=%d, want 1", calls)
	}
}

func TestActivationFailurePersistsCompensatingRollback(t *testing.T) {
	f := newFixture(t)
	proposalRecord := f.submitAndDispatch(t, 3, "rollback")
	f.qualify(t, proposalRecord)
	f.transport.FailNext("activate", "north-1", 1, false)
	f.clock.Advance(20)
	if err := f.service.Advance(context.Background()); err != nil {
		t.Fatal(err)
	}
	result, err := f.service.Result(context.Background(), 3)
	if err != nil || result.FinalState != model.StateRolledBack || len(result.Devices) != 1 || !result.Devices[0].RolledBack {
		t.Fatalf("unexpected compensated result: %+v err=%v", result, err)
	}
	if f.transport.LogicalCalls("rollback", "north-1") != 1 {
		t.Fatal("frozen device was not compensated exactly once")
	}
}

func TestRecoveryRetriesDurableDispatchWithSameIntent(t *testing.T) {
	f := newFixture(t)
	f.transport.FailNext("preinstall", "north-1", 1, false)
	proposalRecord := f.submitAndDispatch(t, 4, "dispatch-recovery")
	view, err := f.service.Rotation(context.Background(), proposalRecord.ID)
	if err != nil || view.Dispatch.Retrying != 1 {
		t.Fatalf("transient task was not persisted: %+v err=%v", view.Dispatch, err)
	}
	f.clock.Advance(2)
	if err := f.service.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	view, err = f.service.Rotation(context.Background(), proposalRecord.ID)
	if err != nil || view.Dispatch.Succeeded != 1 || view.Dispatch.Retrying != 0 {
		t.Fatalf("durable retry did not recover: %+v err=%v", view.Dispatch, err)
	}
	if calls := f.transport.LogicalCalls("preinstall", "north-1"); calls != 1 {
		t.Fatalf("successful logical preinstall calls=%d", calls)
	}
}
