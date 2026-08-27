package store_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
	"geo-link-key-rotation-control/internal/store"
)

var databaseSequence atomic.Int64

func openStore(t *testing.T, faults *store.FaultInjector) *store.Store {
	t.Helper()
	name := fmt.Sprintf("file:store-public-%d?mode=memory&cache=shared", databaseSequence.Add(1))
	repository, err := store.Open(context.Background(), name, faults)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repository.Close() })
	return repository
}

func persistedInput(epoch int64, key string) model.ProposalInput {
	return model.ProposalInput{IdempotencyKey: key, TargetEpoch: epoch,
		Groups:       []model.GroupSpec{{Name: "east", ShardReference: "test://east", Devices: []string{"east-1", "east-2"}}},
		DeadlineSlot: 10, ActivationSlot: 20, SignatureVersion: "ed25519-v1",
		CanonicalVersion: "canon-v1", PolicyVersion: "group-threshold-v1",
		Policy: model.ThresholdPolicy{MinDevicesPerGroup: 1, MinQualifiedGroups: 1}, Signature: "signed"}
}

func createStarted(t *testing.T, repository *store.Store, input model.ProposalInput) model.RotationProposal {
	t.Helper()
	proposalRecord, _, err := repository.CreateProposal(context.Background(), input, "digest-"+input.IdempotencyKey, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	proposalRecord, _, err = repository.StartDispatch(context.Background(), proposalRecord.ID)
	if err != nil {
		t.Fatal(err)
	}
	return proposalRecord
}

func ackInput(proposalRecord model.RotationProposal, device, token string, stage model.AckStage, expected int64) model.AckInput {
	return model.AckInput{ProposalID: proposalRecord.ID, DeviceID: device,
		GroupName: "east", Epoch: proposalRecord.TargetEpoch, IdempotencyToken: token,
		Stage: stage, AcceptedActivationSlot: proposalRecord.ActivationSlot,
		PayloadDigest: "ack-" + token, ExpectedAggregate: expected}
}

func TestProposalIdempotencyEpochConflictAndRegression(t *testing.T) {
	ctx := context.Background()
	repository := openStore(t, nil)
	input := persistedInput(2, "proposal-two")
	first, replay, err := repository.CreateProposal(ctx, input, "digest-two", time.Unix(1, 0))
	if err != nil || replay {
		t.Fatalf("first create failed: replay=%v err=%v", replay, err)
	}
	second, replay, err := repository.CreateProposal(ctx, input, "digest-two", time.Unix(2, 0))
	if err != nil || !replay || second.ID != first.ID {
		t.Fatalf("idempotent replay changed resource: replay=%v err=%v", replay, err)
	}
	_, _, err = repository.CreateProposal(ctx, input, "different", time.Unix(2, 0))
	if !apperr.IsCode(err, apperr.IdempotencyConflict) {
		t.Fatalf("expected idempotency conflict, got %v", err)
	}
	conflict := persistedInput(2, "other-key")
	_, _, err = repository.CreateProposal(ctx, conflict, "other-digest", time.Unix(2, 0))
	if !apperr.IsCode(err, apperr.EpochConflict) {
		t.Fatalf("expected epoch conflict, got %v", err)
	}
	if _, _, err := repository.Finalize(ctx, first.ID, model.StateRolledBack, "", nil, "cancelled", time.Unix(3, 0)); err != nil {
		t.Fatal(err)
	}
	regression := persistedInput(1, "older")
	_, _, err = repository.CreateProposal(ctx, regression, "older-digest", time.Unix(4, 0))
	if !apperr.IsCode(err, apperr.EpochRegression) {
		t.Fatalf("expected epoch regression, got %v", err)
	}
}

func TestAcknowledgementDeduplicationAndConflict(t *testing.T) {
	ctx := context.Background()
	repository := openStore(t, nil)
	proposalRecord := createStarted(t, repository, persistedInput(3, "ack-dedup"))
	input := ackInput(proposalRecord, "east-1", "token-1", model.AckPreinstalled, 0)
	first, err := repository.RecordAcknowledgement(ctx, input, 2, time.Unix(2, 0))
	if err != nil || !first.Counted || first.Aggregate.Version != 1 {
		t.Fatalf("first acknowledgement was not counted: %+v err=%v", first, err)
	}
	replay, err := repository.RecordAcknowledgement(ctx, input, 3, time.Unix(3, 0))
	if err != nil || replay.Counted || replay.Aggregate.Version != 1 || replay.NoticeCode != string(apperr.DuplicateNotCounted) {
		t.Fatalf("unexpected replay result: %+v err=%v", replay, err)
	}
	input.PayloadDigest = "tampered"
	_, err = repository.RecordAcknowledgement(ctx, input, 3, time.Unix(3, 0))
	if !apperr.IsCode(err, apperr.IdempotencyConflict) {
		t.Fatalf("expected token conflict, got %v", err)
	}
}

func TestStageOrderMultiTokenAndFreezeImmutability(t *testing.T) {
	ctx := context.Background()
	repository := openStore(t, nil)
	proposalRecord := createStarted(t, repository, persistedInput(4, "freeze"))
	_, err := repository.RecordAcknowledgement(ctx,
		ackInput(proposalRecord, "east-1", "validate-too-early", model.AckValidated, 0), 2, time.Unix(2, 0))
	if !apperr.IsCode(err, apperr.StageOrder) {
		t.Fatalf("expected stage order violation, got %v", err)
	}
	stages := []model.AckStage{model.AckPreinstalled, model.AckValidated, model.AckSlotAccepted}
	for index, stage := range stages {
		outcome, err := repository.RecordAcknowledgement(ctx,
			ackInput(proposalRecord, "east-1", fmt.Sprintf("stage-%d", index), stage, int64(index)),
			2, time.Unix(int64(index+2), 0))
		if err != nil || !outcome.Counted {
			t.Fatalf("stage %s failed: %+v err=%v", stage, outcome, err)
		}
	}
	frozen, err := repository.GetFrozen(ctx, proposalRecord.ID)
	if err != nil || frozen == nil || len(frozen.Participants) != 1 {
		t.Fatalf("participation did not freeze: %+v err=%v", frozen, err)
	}
	digest := frozen.SnapshotDigest
	late, err := repository.RecordAcknowledgement(ctx,
		ackInput(proposalRecord, "east-2", "late-after-freeze", model.AckPreinstalled, 3), 5, time.Unix(5, 0))
	if err != nil || !late.Late || late.Counted {
		t.Fatalf("post-freeze ack was not retained as late audit: %+v err=%v", late, err)
	}
	again, _ := repository.GetFrozen(ctx, proposalRecord.ID)
	if again.SnapshotDigest != digest || len(again.Participants) != 1 {
		t.Fatal("frozen participation changed after a new acknowledgement")
	}
}

func TestConcurrentOptimisticAcknowledgements(t *testing.T) {
	ctx := context.Background()
	repository := openStore(t, nil)
	input := persistedInput(5, "concurrent")
	input.Policy.MinDevicesPerGroup = 2
	proposalRecord := createStarted(t, repository, input)
	barrier := make(chan struct{})
	results := make(chan error, 2)
	var group sync.WaitGroup
	for index, device := range []string{"east-1", "east-2"} {
		group.Add(1)
		go func(index int, device string) {
			defer group.Done()
			<-barrier
			_, err := repository.RecordAcknowledgement(ctx,
				ackInput(proposalRecord, device, fmt.Sprintf("race-%d", index), model.AckPreinstalled, 0), 2, time.Unix(2, 0))
			results <- err
		}(index, device)
	}
	close(barrier)
	group.Wait()
	close(results)
	var successes, conflicts int
	for err := range results {
		if err == nil {
			successes++
		} else if apperr.IsCode(err, apperr.OptimisticConflict) {
			conflicts++
		} else {
			t.Fatalf("unexpected concurrent error: %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("successes=%d conflicts=%d", successes, conflicts)
	}
}

func TestInjectedCommitFailureRollsBackAndResultIsImmutable(t *testing.T) {
	ctx := context.Background()
	faults := store.NewFaultInjector()
	repository := openStore(t, faults)
	proposalRecord := createStarted(t, repository, persistedInput(6, "fault"))
	firstAck := ackInput(proposalRecord, "east-1", "faulted", model.AckPreinstalled, 0)
	faults.FailNext("ack.record.commit")
	_, err := repository.RecordAcknowledgement(ctx, firstAck, 2, time.Unix(2, 0))
	if !apperr.IsCode(err, apperr.StorageFailure) {
		t.Fatalf("expected injected storage failure, got %v", err)
	}
	retry, err := repository.RecordAcknowledgement(ctx, firstAck, 2, time.Unix(2, 0))
	if err != nil || !retry.Counted || retry.Aggregate.Version != 1 {
		t.Fatalf("transaction left partial state: %+v err=%v", retry, err)
	}
	for index, stage := range []model.AckStage{model.AckValidated, model.AckSlotAccepted} {
		_, err := repository.RecordAcknowledgement(ctx,
			ackInput(proposalRecord, "east-1", fmt.Sprintf("finish-%d", index), stage, int64(index+1)), 3, time.Unix(3, 0))
		if err != nil {
			t.Fatal(err)
		}
	}
	frozen, _ := repository.GetFrozen(ctx, proposalRecord.ID)
	devices := []model.DeviceConclusion{{GroupName: "east", DeviceID: "east-1", Activated: true}}
	result, replayed, err := repository.Finalize(ctx, proposalRecord.ID, model.StateActivated,
		frozen.SnapshotDigest, devices, "complete", time.Unix(20, 0))
	if err != nil || replayed {
		t.Fatalf("publish failed: %+v replay=%v err=%v", result, replayed, err)
	}
	same, replayed, err := repository.Finalize(ctx, proposalRecord.ID, model.StateActivated,
		frozen.SnapshotDigest, devices, "complete", time.Unix(21, 0))
	if err != nil || !replayed || same.ResultDigest != result.ResultDigest {
		t.Fatalf("identical publication was unstable: %+v replay=%v err=%v", same, replayed, err)
	}
	_, _, err = repository.Finalize(ctx, proposalRecord.ID, model.StateActivated,
		frozen.SnapshotDigest, devices, "different", time.Unix(22, 0))
	if !apperr.IsCode(err, apperr.ResultConflict) {
		t.Fatalf("expected immutable result conflict, got %v", err)
	}
}
