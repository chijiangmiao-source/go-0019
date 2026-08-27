package coordinator

import (
	"context"
	"fmt"
	"sync"

	"geo-link-key-rotation-control/internal/apperr"
)

// DeviceTransport is implemented by protocol adapters. Every method receives a
// durable operation ID so a device can make repeated physical requests idempotent.
type DeviceTransport interface {
	Preinstall(ctx context.Context, deviceID, groupName, shardReference, operationID string) error
	ValidateSlot(ctx context.Context, deviceID string, epoch, activationSlot int64, operationID string) error
	Activate(ctx context.Context, deviceID string, epoch, activationSlot int64, operationID string) error
	Rollback(ctx context.Context, deviceID string, epoch int64, operationID string) error
}

// TransportError distinguishes retryable loss from a permanent device refusal.
type TransportError struct {
	Code      apperr.Code
	Permanent bool
	Message   string
}

func (e *TransportError) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

type failurePlan struct {
	remaining int
	permanent bool
}

// MemoryTransport is an idempotent protocol simulator useful for local service
// operation and deterministic public tests. Successful operation IDs execute once.
type MemoryTransport struct {
	mu            sync.Mutex
	completed     map[string]struct{}
	logicalCalls  map[string]int
	physicalCalls map[string]int
	failures      map[string]*failurePlan
	active        int
	maxActive     int
}

func NewMemoryTransport() *MemoryTransport {
	return &MemoryTransport{completed: make(map[string]struct{}),
		logicalCalls: make(map[string]int), physicalCalls: make(map[string]int),
		failures: make(map[string]*failurePlan)}
}

func transportKey(phase, device string) string { return phase + ":" + device }

// FailNext arranges transient or permanent errors for a phase/device pair.
func (m *MemoryTransport) FailNext(phase, device string, count int, permanent bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failures[transportKey(phase, device)] = &failurePlan{remaining: count, permanent: permanent}
}

func (m *MemoryTransport) invoke(ctx context.Context, phase, device, operationID string) error {
	m.mu.Lock()
	m.physicalCalls[transportKey(phase, device)]++
	if _, complete := m.completed[operationID]; complete {
		m.mu.Unlock()
		return nil
	}
	m.active++
	if m.active > m.maxActive {
		m.maxActive = m.active
	}
	plan := m.failures[transportKey(phase, device)]
	m.mu.Unlock()

	select {
	case <-ctx.Done():
		m.mu.Lock()
		m.active--
		m.mu.Unlock()
		return &TransportError{Code: apperr.DeviceUnreachable, Message: ctx.Err().Error()}
	default:
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.active--
	if plan != nil && plan.remaining > 0 {
		plan.remaining--
		code := apperr.DeviceUnreachable
		if plan.permanent {
			code = apperr.DeviceRejected
		}
		return &TransportError{Code: code, Permanent: plan.permanent, Message: "configured device failure"}
	}
	m.completed[operationID] = struct{}{}
	m.logicalCalls[transportKey(phase, device)]++
	return nil
}

func (m *MemoryTransport) Preinstall(ctx context.Context, deviceID, groupName, shardReference, operationID string) error {
	return m.invoke(ctx, "preinstall", deviceID, operationID+":preinstall")
}

func (m *MemoryTransport) ValidateSlot(ctx context.Context, deviceID string, epoch, activationSlot int64, operationID string) error {
	return m.invoke(ctx, "validate", deviceID, operationID+":validate")
}

func (m *MemoryTransport) Activate(ctx context.Context, deviceID string, epoch, activationSlot int64, operationID string) error {
	return m.invoke(ctx, "activate", deviceID, operationID+":activate")
}

func (m *MemoryTransport) Rollback(ctx context.Context, deviceID string, epoch int64, operationID string) error {
	return m.invoke(ctx, "rollback", deviceID, operationID+":rollback")
}

func (m *MemoryTransport) LogicalCalls(phase, device string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.logicalCalls[transportKey(phase, device)]
}

func (m *MemoryTransport) PhysicalCalls(phase, device string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.physicalCalls[transportKey(phase, device)]
}

func (m *MemoryTransport) MaxConcurrent() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.maxActive
}
