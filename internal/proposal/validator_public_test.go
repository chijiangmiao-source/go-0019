package proposal_test

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"testing"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
	"geo-link-key-rotation-control/internal/proposal"
)

func testValidator(t *testing.T) (*proposal.Validator, ed25519.PrivateKey) {
	t.Helper()
	seed := sha256.Sum256([]byte("public-validator-test-vector"))
	privateKey := ed25519.NewKeyFromSeed(seed[:])
	verifier, err := proposal.NewEd25519V1(privateKey.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	return proposal.NewValidator([]proposal.SignatureVerifier{verifier}), privateKey
}

func validInput() model.ProposalInput {
	return model.ProposalInput{
		IdempotencyKey: "vector-001", TargetEpoch: 7,
		Groups:       []model.GroupSpec{{Name: "shanghai", ShardReference: "vault://shares/shanghai/7", Devices: []string{"sh-02", "sh-01"}}},
		DeadlineSlot: 100, ActivationSlot: 120, SignatureVersion: "ed25519-v1",
		CanonicalVersion: "canon-v1", PolicyVersion: "group-threshold-v1",
		Policy: model.ThresholdPolicy{MinDevicesPerGroup: 1, MinQualifiedGroups: 1},
	}
}

func signInput(t *testing.T, validator *proposal.Validator, privateKey ed25519.PrivateKey, input *model.ProposalInput) {
	t.Helper()
	payload, err := validator.CanonicalBytes(*input)
	if err != nil {
		t.Fatal(err)
	}
	input.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(privateKey, payload))
}

func TestEd25519CanonicalVector(t *testing.T) {
	validator, privateKey := testValidator(t)
	input := validInput()
	signInput(t, validator, privateKey, &input)
	digest, err := validator.Validate(input)
	if err != nil {
		t.Fatalf("fixed vector rejected: %v", err)
	}
	if digest != "1023abece769994d8d3fe22d79241573a6687177d9d08800c73eb34d05dd0b49" {
		t.Fatalf("canonical digest changed: %s", digest)
	}
}

func TestSignedFieldTamperingRejected(t *testing.T) {
	validator, privateKey := testValidator(t)
	input := validInput()
	signInput(t, validator, privateKey, &input)
	input.ActivationSlot++
	_, err := validator.Validate(input)
	if !apperr.IsCode(err, apperr.InvalidSignature) {
		t.Fatalf("expected INVALID_SIGNATURE, got %v", err)
	}
}

func TestUnknownVersionsDoNotDowngrade(t *testing.T) {
	validator, privateKey := testValidator(t)
	for name, mutate := range map[string]func(*model.ProposalInput){
		"signature": func(input *model.ProposalInput) { input.SignatureVersion = "ed25519-v0" },
		"canonical": func(input *model.ProposalInput) { input.CanonicalVersion = "canon-v0" },
		"policy":    func(input *model.ProposalInput) { input.PolicyVersion = "threshold-v0" },
	} {
		t.Run(name, func(t *testing.T) {
			input := validInput()
			mutate(&input)
			input.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(privateKey, []byte("irrelevant")))
			_, err := validator.Validate(input)
			if !apperr.IsCode(err, apperr.UnsupportedVersion) {
				t.Fatalf("expected UNSUPPORTED_VERSION, got %v", err)
			}
		})
	}
}

func TestInvalidShardReferenceRejectedBeforeSignature(t *testing.T) {
	validator, _ := testValidator(t)
	input := validInput()
	input.Groups[0].ShardReference = "plaintext-secret"
	_, err := validator.CanonicalBytes(input)
	if !apperr.IsCode(err, apperr.InvalidRequest) {
		t.Fatalf("expected INVALID_REQUEST, got %v", err)
	}
}
