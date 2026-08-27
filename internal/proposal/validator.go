package proposal

import (
	"fmt"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

// Validator selects exact algorithm/encoding/policy versions and verifies all
// signed fields. It never falls back to another registered version.
type Validator struct {
	canonicalizers map[string]Canonicalizer
	verifiers      map[string]SignatureVerifier
	policies       map[string]struct{}
}

func NewValidator(verifiers []SignatureVerifier) *Validator {
	v := &Validator{
		canonicalizers: make(map[string]Canonicalizer),
		verifiers:      make(map[string]SignatureVerifier),
		policies:       map[string]struct{}{"group-threshold-v1": {}},
	}
	v.RegisterCanonicalizer(CanonicalV1{})
	v.RegisterCanonicalizer(CanonicalJSONV2{})
	for _, verifier := range verifiers {
		v.RegisterVerifier(verifier)
	}
	return v
}

func (v *Validator) RegisterCanonicalizer(c Canonicalizer) {
	v.canonicalizers[c.Version()] = c
}

func (v *Validator) RegisterVerifier(verifier SignatureVerifier) {
	v.verifiers[verifier.Version()] = verifier
}

// CanonicalBytes exposes the exact bytes callers must sign.
func (v *Validator) CanonicalBytes(input model.ProposalInput) ([]byte, error) {
	if err := validateStructure(input); err != nil {
		return nil, err
	}
	if _, ok := v.policies[input.PolicyVersion]; !ok {
		return nil, apperr.New(apperr.UnsupportedVersion, fmt.Sprintf("unknown policy version %q", input.PolicyVersion))
	}
	canonicalizer, ok := v.canonicalizers[input.CanonicalVersion]
	if !ok {
		return nil, apperr.New(apperr.UnsupportedVersion, fmt.Sprintf("unknown canonical version %q", input.CanonicalVersion))
	}
	if _, ok := v.verifiers[input.SignatureVersion]; !ok {
		return nil, apperr.New(apperr.UnsupportedVersion, fmt.Sprintf("unknown signature version %q", input.SignatureVersion))
	}
	return canonicalizer.Encode(input)
}

// Validate verifies structure, version selection and signature, returning a digest.
func (v *Validator) Validate(input model.ProposalInput) (string, error) {
	payload, err := v.CanonicalBytes(input)
	if err != nil {
		return "", err
	}
	verifier := v.verifiers[input.SignatureVersion]
	if err := verifier.Verify(payload, input.Signature); err != nil {
		return "", err
	}
	return model.DigestBytes(payload), nil
}
