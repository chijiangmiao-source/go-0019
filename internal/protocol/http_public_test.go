package protocol_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"geo-link-key-rotation-control/internal/coordinator"
	"geo-link-key-rotation-control/internal/model"
	"geo-link-key-rotation-control/internal/proposal"
	"geo-link-key-rotation-control/internal/protocol"
	"geo-link-key-rotation-control/internal/rotation"
	"geo-link-key-rotation-control/internal/store"
)

var httpDatabase atomic.Int64

type httpFixture struct {
	handler   http.Handler
	validator *proposal.Validator
	private   ed25519.PrivateKey
}

func newHTTPFixture(t *testing.T) *httpFixture {
	t.Helper()
	seed := sha256.Sum256([]byte("http-public-contract-key"))
	privateKey := ed25519.NewKeyFromSeed(seed[:])
	verifier, _ := proposal.NewEd25519V1(privateKey.Public().(ed25519.PublicKey))
	validator := proposal.NewValidator([]proposal.SignatureVerifier{verifier})
	repository, err := store.Open(context.Background(),
		fmt.Sprintf("file:http-%d?mode=memory&cache=shared", httpDatabase.Add(1)), nil)
	if err != nil {
		t.Fatal(err)
	}
	clock := rotation.NewManualClock(1)
	service := coordinator.New(repository, validator, clock, coordinator.NewMemoryTransport(), coordinator.Config{})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := protocol.NewServer(service, clock, true, logger).Handler()
	t.Cleanup(func() {
		_ = repository.Close()
	})
	return &httpFixture{handler: handler, validator: validator, private: privateKey}
}

func (f *httpFixture) input(t *testing.T) model.ProposalInput {
	t.Helper()
	input := model.ProposalInput{IdempotencyKey: "http-proposal", TargetEpoch: 11,
		Groups:       []model.GroupSpec{{Name: "west", ShardReference: "test://secret-reference", Devices: []string{"west-1"}}},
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

func requestJSON(t *testing.T, handler http.Handler, method, target string, body any) (int, string) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	}
	request := httptest.NewRequest(method, target, reader)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.String()
}

func TestHealthAndClockAdminContract(t *testing.T) {
	fixture := newHTTPFixture(t)
	status, body := requestJSON(t, fixture.handler, http.MethodGet, "/healthz", nil)
	if status != http.StatusOK || !strings.Contains(body, `"status":"ok"`) {
		t.Fatalf("health status=%d body=%s", status, body)
	}
	status, body = requestJSON(t, fixture.handler, http.MethodPost, "/v1/admin/clock/advance", map[string]int64{"slot": 2})
	if status != http.StatusOK || !strings.Contains(body, `"logical_slot":2`) {
		t.Fatalf("clock status=%d body=%s", status, body)
	}
	status, body = requestJSON(t, fixture.handler, http.MethodPost, "/v1/admin/clock/advance", map[string]int64{"slot": 1})
	if status != http.StatusBadRequest || !strings.Contains(body, "INVALID_REQUEST") {
		t.Fatalf("backward clock status=%d body=%s", status, body)
	}
}

func TestProposalHTTPIdempotencyAndSafeQuery(t *testing.T) {
	fixture := newHTTPFixture(t)
	input := fixture.input(t)
	status, body := requestJSON(t, fixture.handler, http.MethodPost, "/v1/rotations", input)
	if status != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", status, body)
	}
	var created struct {
		ProposalID string `json:"proposal_id"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil || created.ProposalID == "" {
		t.Fatalf("invalid create response: %s err=%v", body, err)
	}
	status, replayBody := requestJSON(t, fixture.handler, http.MethodPost, "/v1/rotations", input)
	if status != http.StatusOK || !strings.Contains(replayBody, `"idempotent_replay":true`) {
		t.Fatalf("replay status=%d body=%s", status, replayBody)
	}
	status, body = requestJSON(t, fixture.handler, http.MethodPost, "/v1/rotations/"+created.ProposalID+"/dispatch", nil)
	if status != http.StatusAccepted {
		t.Fatalf("dispatch status=%d body=%s", status, body)
	}
	status, body = requestJSON(t, fixture.handler, http.MethodGet, "/v1/rotations/"+created.ProposalID, nil)
	if status != http.StatusOK {
		t.Fatalf("query status=%d body=%s", status, body)
	}
	if strings.Contains(body, input.Groups[0].ShardReference) || strings.Contains(body, input.Signature) {
		t.Fatalf("query leaked signed secret metadata: %s", body)
	}
}

func TestStableHTTPErrorCodes(t *testing.T) {
	fixture := newHTTPFixture(t)
	status, body := requestJSON(t, fixture.handler, http.MethodGet, "/v1/epochs/99/result", nil)
	if status != http.StatusNotFound || !strings.Contains(body, "RESULT_NOT_READY") {
		t.Fatalf("not-ready status=%d body=%s", status, body)
	}
	input := fixture.input(t)
	input.CanonicalVersion = "unknown"
	status, body = requestJSON(t, fixture.handler, http.MethodPost, "/v1/rotations", input)
	if status != http.StatusUnprocessableEntity || !strings.Contains(body, "UNSUPPORTED_VERSION") {
		t.Fatalf("version status=%d body=%s", status, body)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/rotations", strings.NewReader(`{"unknown":true}`))
	recorder := httptest.NewRecorder()
	fixture.handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("malformed request status=%d", recorder.Code)
	}
}
