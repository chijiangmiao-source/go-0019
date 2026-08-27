package coordinator

import (
	"context"
	"errors"
	"sync"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

type DispatcherConfig struct {
	Concurrency int
	MaxAttempts int
	RetrySlots  int64
	CallTimeout time.Duration
}

func (c DispatcherConfig) normalized() DispatcherConfig {
	if c.Concurrency <= 0 {
		c.Concurrency = 4
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 3
	}
	if c.RetrySlots <= 0 {
		c.RetrySlots = 1
	}
	if c.CallTimeout <= 0 {
		c.CallTimeout = 2 * time.Second
	}
	return c
}

// Dispatcher executes previously persisted task intents with bounded concurrency.
type Dispatcher struct {
	store     DispatchRepository
	transport DeviceTransport
	config    DispatcherConfig
}

func NewDispatcher(repository DispatchRepository, transport DeviceTransport, config DispatcherConfig) *Dispatcher {
	return &Dispatcher{store: repository, transport: transport, config: config.normalized()}
}

type dispatchCompletion struct {
	task      model.DispatchTask
	success   bool
	permanent bool
	code      string
	err       error
}

// RunDue performs one bounded scan. It persists completion after every call.
func (d *Dispatcher) RunDue(ctx context.Context, slot int64) (int, error) {
	tasks, err := d.store.ClaimDispatchTasks(ctx, slot, d.config.Concurrency, d.config.MaxAttempts)
	if err != nil || len(tasks) == 0 {
		return 0, err
	}
	completed := make(chan dispatchCompletion, len(tasks))
	var workers sync.WaitGroup
	for _, task := range tasks {
		task := task
		workers.Add(1)
		go func() {
			defer workers.Done()
			callCtx, cancel := context.WithTimeout(ctx, d.config.CallTimeout)
			defer cancel()
			failure := d.transport.Preinstall(callCtx, task.DeviceID, task.GroupName,
				task.ShardReference, task.OperationID)
			if failure == nil {
				proposal, readErr := d.store.GetProposal(callCtx, task.ProposalID)
				if readErr != nil {
					completed <- dispatchCompletion{task: task, err: readErr}
					return
				}
				failure = d.transport.ValidateSlot(callCtx, task.DeviceID, proposal.TargetEpoch,
					proposal.ActivationSlot, task.OperationID)
			}
			completion := dispatchCompletion{task: task, success: failure == nil}
			if failure != nil {
				var transportErr *TransportError
				if errors.As(failure, &transportErr) {
					completion.permanent = transportErr.Permanent
					completion.code = string(transportErr.Code)
				} else {
					completion.code = string(apperr.DeviceUnreachable)
				}
			}
			completed <- completion
		}()
	}
	workers.Wait()
	close(completed)
	var firstErr error
	for completion := range completed {
		if completion.err != nil {
			firstErr = completion.err
			continue
		}
		permanent := completion.permanent || (!completion.success && completion.task.Attempts >= d.config.MaxAttempts)
		if err := d.store.CompleteDispatchTask(ctx, completion.task.OperationID,
			completion.success, permanent, completion.code, slot+d.config.RetrySlots); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return len(tasks), firstErr
}
