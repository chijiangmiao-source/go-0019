package rotation_test

import (
	"testing"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
	"geo-link-key-rotation-control/internal/rotation"
)

func TestAllApprovedTransitions(t *testing.T) {
	legal := [][2]model.RotationState{
		{model.StateProposed, model.StatePreinstalling},
		{model.StateProposed, model.StateRolledBack},
		{model.StateProposed, model.StateTerminated},
		{model.StatePreinstalling, model.StatePendingActivation},
		{model.StatePreinstalling, model.StateRolledBack},
		{model.StatePreinstalling, model.StateTerminated},
		{model.StatePendingActivation, model.StateActivated},
		{model.StatePendingActivation, model.StateRolledBack},
		{model.StatePendingActivation, model.StateTerminated},
	}
	for _, edge := range legal {
		if err := rotation.ValidateTransition(edge[0], edge[1]); err != nil {
			t.Errorf("legal transition %s -> %s rejected: %v", edge[0], edge[1], err)
		}
	}
}

func TestTerminalStatesAreImmutable(t *testing.T) {
	for _, terminal := range []model.RotationState{model.StateActivated, model.StateRolledBack, model.StateTerminated} {
		for _, target := range rotation.States() {
			err := rotation.ValidateTransition(terminal, target)
			if !apperr.IsCode(err, apperr.IllegalTransition) {
				t.Errorf("terminal transition %s -> %s was accepted", terminal, target)
			}
		}
	}
}

func TestStateMachineRejectsSkippedStages(t *testing.T) {
	illegal := [][2]model.RotationState{
		{model.StateProposed, model.StatePendingActivation},
		{model.StateProposed, model.StateActivated},
		{model.StatePreinstalling, model.StateActivated},
		{model.StateRolledBack, model.StateActivated},
	}
	for _, edge := range illegal {
		if err := rotation.ValidateTransition(edge[0], edge[1]); !apperr.IsCode(err, apperr.IllegalTransition) {
			t.Errorf("expected ILLEGAL_TRANSITION for %s -> %s, got %v", edge[0], edge[1], err)
		}
	}
}

func TestManualClockIsMonotonicAtBoundary(t *testing.T) {
	clock := rotation.NewManualClock(10)
	if !clock.Advance(10) || !clock.Advance(11) {
		t.Fatal("same/next slot should be accepted")
	}
	if clock.Advance(9) || clock.Slot() != 11 {
		t.Fatal("clock moved backward")
	}
}
