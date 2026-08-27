package proposal

import (
	"crypto/ed25519"
	"encoding/base64"

	"geo-link-key-rotation-control/internal/apperr"
)

// SignatureVerifier verifies one explicitly versioned signature scheme.
type SignatureVerifier interface {
	Version() string
	Verify(payload []byte, encodedSignature string) error
}

type Ed25519V1 struct {
	publicKey ed25519.PublicKey
}

func NewEd25519V1(publicKey ed25519.PublicKey) (*Ed25519V1, error) {
	if len(publicKey) != ed25519.PublicKeySize {
		return nil, apperr.New(apperr.InvalidRequest, "Ed25519 public key must contain 32 bytes")
	}
	copyKey := append(ed25519.PublicKey(nil), publicKey...)
	return &Ed25519V1{publicKey: copyKey}, nil
}

func (v *Ed25519V1) Version() string { return "ed25519-v1" }

func (v *Ed25519V1) Verify(payload []byte, encodedSignature string) error {
	signature, err := base64.StdEncoding.DecodeString(encodedSignature)
	if err != nil || len(signature) != ed25519.SignatureSize {
		return apperr.New(apperr.InvalidSignature, "signature is not valid base64 Ed25519 data")
	}
	if !ed25519.Verify(v.publicKey, payload, signature) {
		return apperr.New(apperr.InvalidSignature, "signature verification failed")
	}
	return nil
}
