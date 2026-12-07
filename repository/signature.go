package repository

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ttab/hybridsig/sigchain"
)

// MetaSignature is the name of the S3 object metadata value that carries the
// signature of an archive object: the whole signature string for a classical
// signature, the ref for a hybrid one.
const MetaSignature = "elephant-signature"

// SigningKey is an archive signing key with a validity window. The JSON
// representation is the spec stored in the signing_keys table.
type SigningKey = sigchain.SigningKey

// SigningKeySet is a concurrency-safe collection of signing keys.
type SigningKeySet = sigchain.SigningKeySet

// SignatureRef returns what a field that names another signature holds: the
// string itself for a classical signature, and the string without its
// signature segment for a hybrid one. A ref is accepted and returned as it
// is. The empty string, which is what the first object in a chain has for a
// parent, is returned as it is.
func SignatureRef(signature string) (string, error) {
	if signature == "" {
		return "", nil
	}

	ref, err := sigchain.Ref(signature)
	if err != nil {
		return "", fmt.Errorf("invalid signature: %w", err)
	}

	return ref, nil
}

// signatureSidecarSuffix ends the key of every signature sidecar.
const signatureSidecarSuffix = ".sig"

// SignatureSidecarKey returns the key of the sidecar object that holds the
// full signature string of the archive object at key, given the ref of that
// signature. Only objects with a hybrid signature have a sidecar: a hybrid
// signature doesn't fit in the S3 object metadata, so the metadata holds the
// ref and the sidecar the whole string. The key is
// "<object key>.<digest>.sig", and the digest in it ties the sidecar to one
// exact content of the object, also when the object is overwritten.
func SignatureSidecarKey(key string, hybridRef string) (string, error) {
	sig, err := sigchain.Ref(hybridRef)
	if err != nil {
		return "", fmt.Errorf("invalid signature ref: %w", err)
	}

	segs := strings.Split(sig, ".")
	if len(segs) != 4 || segs[1] != sigchain.SuiteMLDSA87ES384 {
		return "", errors.New("a classical signature has no sidecar")
	}

	return key + "." + segs[3] + signatureSidecarSuffix, nil
}

// IsSignatureSidecar reports whether an archive object key is the key of a
// signature sidecar rather than of an archive object. Code that lists a
// prefix and parses what it finds must skip these.
func IsSignatureSidecar(key string) bool {
	return strings.HasSuffix(key, signatureSidecarSuffix)
}
