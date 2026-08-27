package rotation

import (
	"fmt"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

var transitions = map[model.RotationState]map[model.RotationState]struct{}{
	model.StateProposed: {
		model.StatePreinstalling: {},
		model.StateRolledBack:    {},
		model.StateTerminated:    {},
	},
	model.StatePreinstalling: {
		model.StatePendingActivation: {},
		model.StateRolledBack:        {},
		model.StateTerminated:        {},
	},
	model.StatePendingActivation: {
		model.StateActivated:  {},
		model.StateRolledBack: {},
		model.StateTerminated: {},
	},
}

// CanTransition reports whether the six-state rotation machine permits an edge.
func CanTransition(from, to model.RotationState) bool {
	_, ok := transitions[from][to]
	return ok
}

// ValidateTransition returns ILLEGAL_TRANSITION without modifying state.
func ValidateTransition(from, to model.RotationState) error {
	if CanTransition(from, to) {
		return nil
	}
	return apperr.New(apperr.IllegalTransition, fmt.Sprintf("cannot move from %s to %s", from, to))
}

// States returns a copy of the complete protocol state set.
func States() []model.RotationState {
	return []model.RotationState{
		model.StateProposed,
		model.StatePreinstalling,
		model.StatePendingActivation,
		model.StateActivated,
		model.StateRolledBack,
		model.StateTerminated,
	}
}
