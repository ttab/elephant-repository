package repository_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ttab/elephant-repository/repository"
	"github.com/ttab/elephantine/test"
	"github.com/ttab/hybridsig/sigchain"
)

const testKeys = `
{
  "keys": [
    {
      "spec": {
        "kid": "1",
        "kty": "EC",
        "crv": "P-384",
        "x": "ZUDlr2yupapraQCNJoQFkjWzRUWOyGhDgAyH13JXUSpOnbAXj8nVTvnkb4sylvBn",
        "y": "0yBvbGVpI6zedg6-L557otpzAismJtUo3sT0TXNZ3V1cvK1kolF676AYrWr4O5La",
        "d": "mAitE7EdUT309X6p7_HhEznZ4drWLIgt0-mo4rapGLB25HPyM2E0VV7ubbuImnwW"
      },
      "iat": "2023-02-07T09:41:28.982611157+01:00",
      "nbf": "2023-02-07T09:41:28.978040057+01:00",
      "naf": "2023-08-07T09:41:28.978040057+01:00"
    },
    {
      "spec": {
        "kid": "2",
        "kty": "EC",
        "crv": "P-384",
        "x": "v-zN5KxfjvEN_u6zsSzQWbwIq2fTTT2kF_6j_f49fCZe95bQyBUNMlke1BQBsyvC",
        "y": "IWcfPxJbSnvJqqNZJD3VbR2IyVYlJBbwm4zwvGJrRjeRekRnNwqdoJgzrFF1jcmD",
        "d": "JzE_htB--5rJKvG6ju3-yG9ryLJL0qQnwiLvfesuktsxukhULklo7qvl0SDLFniS"
      },
      "iat": "2023-02-07T09:41:36.937793126+01:00",
      "nbf": "2023-03-09T09:41:36.937433654+01:00",
      "naf": "2023-09-09T09:41:36.937433654+01:00"
    },
    {
      "spec": {
        "kid": "3",
        "kty": "EC",
        "crv": "P-384",
        "x": "u-l15_9AxxZ1_mBXH19nFXIn26FXkTWYnduAa4YxgwyC6GejOe5Fd8Nd5KC0DiYE",
        "y": "hpVgQrkuq2rrjL3AbC-DekT0qDGDtqiD-Clyxo8GriEj9rFWebdQd0goSA_lBAwt",
        "d": "L7QQrqufQuI7RwLyl7x-dpLEAwNxJdu_11wNeWwdA8eY61ziJZ0zI7XxRCUd8guE"
      },
      "iat": "2023-02-07T10:40:56.863462372+01:00",
      "nbf": "2023-04-09T10:40:56.863106953+01:00",
      "naf": "2023-10-09T10:40:56.863106953+01:00"
    }
  ]
}`

//nolint:lll
const (
	testSignature = `v1.1.vZr1mhSxTiT_LNBP4S8eXfGUrmazfdjVZRGWoV2bhYE.MGUCMQDAPPOW2qn7XtSEsvr0Iy5u9n12vZZTZVruKj15AC7x5u2uzzbgCIXHvgjP9rksNS4CMAH_XbIUBXxtZDr-rRL-q53w0UnGZmszWp6W__reZuZ5kazFXjoc_4Fr1uA1T-kGcw`
	badSignature  = `v1.1.vZr1mhSxTiT_LNBP4S8eXfGUrmazfdjVZRGWoV2bhYE.MGYCMQDqIFIWo2gE9n2Hp7mzsfvFK2E-i0A-sa6pJSXSbpwiUjwi32OIsfFPHdO9_C-bescCMQCGr_xCyqGk1vqyt3q4Qxa-SpcK9ESu4gYKeeBx86kndRCkT7pBTL8VezOJ-W2K8FU`
)

func getTestKeys(t test.TestingT) *repository.SigningKeySet {
	t.Helper()

	var set repository.SigningKeySet

	err := json.Unmarshal([]byte(testKeys), &set)
	test.Mustf(t, err, "unmarshal test keys")

	return &set
}

func TestArchiveSignature_GenerateAndVerify(t *testing.T) {
	keys := getTestKeys(t)

	keySelection := map[string]time.Time{
		"1": time.Date(2023, 2, 10, 0, 0, 0, 0, time.UTC),
		"2": time.Date(2023, 3, 10, 0, 0, 0, 0, time.UTC),
	}

	for kid, t0 := range keySelection {
		key := keys.CurrentKey(t0)
		test.NotNilf(t, key,
			"expected there to be a current key for %v", t0)
		test.Equalf(t, kid, key.Spec.KeyID, "correct key selected")

		someData := []byte(`{"my":"json"}`)

		sig, err := sigchain.Sign(key.Spec, sigchain.VersionV1, someData)
		test.Mustf(t, err, "generate signature")
		test.Equalf(t, sig.KeyID, key.Spec.KeyID,
			"correct key ID declared by signature")
		test.Equalf(t, false, sig.IsHybrid(),
			"an EC key must give a classical signature")

		err = sig.Verify(key.Spec)
		test.Mustf(t, err, "verify generated signature")

		err = sig.CheckContent(someData)
		test.Mustf(t, err, "check content against generated signature")
	}
}

func TestArchiveSignature_ParseAndVerify(t *testing.T) {
	keys := getTestKeys(t)

	sig, err := sigchain.Parse(testSignature)
	test.Mustf(t, err, "parse signature")

	key := keys.GetKeyByID(sig.KeyID)
	test.NotNilf(t, key, "look up key")

	err = sig.Verify(key.Spec)
	test.Mustf(t, err, "verify parsed signature")

	test.Equalf(t, testSignature, sig.String(),
		"a classical signature must round trip unchanged")
}

func TestArchiveSignature_ParseAndDetectBadSignature(t *testing.T) {
	keys := getTestKeys(t)

	sig, err := sigchain.Parse(badSignature)
	test.Mustf(t, err, "parse signature")

	key := keys.GetKeyByID(sig.KeyID)
	test.NotNilf(t, key, "look up key")

	err = sig.Verify(key.Spec)
	test.MustNotf(t, err, "expect to get error for bad signature")
}

// legacyArchive is material written by the implementation that predates
// hybridsig: signing key specs as rakutentech/jwk-go stored them in the
// signing_keys table, the public JWKs it served for them, and a chain of
// archive objects with the signatures it made.
type legacyArchive struct {
	Keys []struct {
		Kid       string `json:"kid"`
		Spec      string `json:"spec"`
		PublicJWK string `json:"public_jwk"`
	} `json:"keys"`
	Objects []legacyObject `json:"objects"`
}

type legacyObject struct {
	Key       string `json:"key"`
	Body      string `json:"body"`
	Signature string `json:"signature"`
}

func loadLegacyArchive(t *testing.T) (legacyArchive, *repository.SigningKeySet) {
	t.Helper()

	var legacy legacyArchive

	data, err := os.ReadFile(
		filepath.Join("..", "testdata", "legacy_archive.json"))
	test.Mustf(t, err, "read legacy archive fixture")

	err = json.Unmarshal(data, &legacy)
	test.Mustf(t, err, "unmarshal legacy archive fixture")

	var set repository.SigningKeySet

	for _, k := range legacy.Keys {
		var sk repository.SigningKey

		err := json.Unmarshal([]byte(k.Spec), &sk)
		test.Mustf(t, err, "unmarshal stored key spec %q", k.Kid)

		set.Keys = append(set.Keys, sk)
	}

	return legacy, &set
}

// TestLegacySigningKeys proves that the key specs that are stored in the
// signing_keys table today are read unchanged, and that the public keys we
// serve and archive for them are byte for byte what they were.
func TestLegacySigningKeys(t *testing.T) {
	legacy, set := loadLegacyArchive(t)

	for i, k := range legacy.Keys {
		sk := set.Keys[i]

		test.Equalf(t, k.Kid, sk.Spec.KeyID, "key ID of stored key")
		test.Equalf(t, false, sk.Spec.IsHybrid(),
			"a stored EC key is a classical key")

		// The stored form has to survive a round trip, another
		// replica may still be running the old code.
		stored, err := json.Marshal(&sk)
		test.Mustf(t, err, "marshal stored key spec %q", k.Kid)

		test.EqualDiff(t,
			unmarshalAny(t, k.Spec), unmarshalAny(t, string(stored)),
			"stored key spec %q after a round trip", k.Kid)

		pub, err := repository.MarshalPublicSigningKey(sk)
		test.Mustf(t, err, "marshal public key %q", k.Kid)

		test.Equalf(t, k.PublicJWK, string(pub),
			"public JWK of key %q", k.Kid)
	}
}

// TestLegacySignatures proves that archive objects signed before the move
// to hybridsig verify as they did, against the keys as they are stored.
func TestLegacySignatures(t *testing.T) {
	legacy, set := loadLegacyArchive(t)

	parent := ""

	for _, o := range legacy.Objects {
		sig, err := sigchain.Parse(o.Signature)
		test.Mustf(t, err, "parse signature of %s", o.Key)

		test.Equalf(t, sigchain.VersionV1, sig.Version, "signature version")
		test.Equalf(t, false, sig.IsHybrid(), "a classical signature")
		test.Equalf(t, o.Signature, sig.String(),
			"the signature string must round trip unchanged")

		key := set.GetKeyByID(sig.KeyID)
		test.NotNilf(t, key, "look up key %q", sig.KeyID)

		test.Mustf(t, sig.Verify(key.Spec), "verify signature of %s", o.Key)
		test.Mustf(t, sig.CheckContent([]byte(o.Body)),
			"check content of %s", o.Key)

		var obj repository.ArchivedDocumentVersion

		err = json.Unmarshal([]byte(o.Body), &obj)
		test.Mustf(t, err, "unmarshal %s", o.Key)

		test.Equalf(t, true, key.UsableAt(obj.Archived),
			"key %q must be usable at the archived time", sig.KeyID)

		// A classical signature is its own ref, so the parent field
		// of a child is compared with the whole string, as always.
		ref, err := repository.SignatureRef(parent)
		test.Mustf(t, err, "get ref of parent signature")
		test.Equalf(t, ref, obj.ParentSignature, "parent of %s", o.Key)

		// Any change to the content must be detected.
		tampered := bytes.Replace([]byte(o.Body),
			[]byte("Legacy"), []byte("Legacy!"), 1)
		test.MustNotf(t, sig.CheckContent(tampered),
			"tampered content of %s must not match", o.Key)

		parent = o.Signature
	}
}

func unmarshalAny(t *testing.T, data string) any {
	t.Helper()

	var v any

	err := json.Unmarshal([]byte(data), &v)
	test.Mustf(t, err, "unmarshal JSON")

	return v
}

// signatureVectors are the signature string test vectors of
// github.com/ttab/hybridsig.
type signatureVectors struct {
	ClassicalKey struct {
		PublicJWK json.RawMessage `json:"public_jwk"`
	} `json:"classical_key"`
	HybridKey struct {
		PrivateJWK json.RawMessage `json:"private_jwk"`
		PublicJWK  json.RawMessage `json:"public_jwk"`
	} `json:"hybrid_key"`
	ClassicalParent    signedVector `json:"classical_parent"`
	V1ChildOfClassical signedVector `json:"v1_child_of_classical"`
	V1ChildOfHybrid    signedVector `json:"v1_child_of_hybrid"`
	Invalid            []struct {
		Name      string `json:"name"`
		Signature string `json:"signature"`
	} `json:"invalid"`
}

type signedVector struct {
	Body      string `json:"body"`
	Ref       string `json:"ref"`
	Signature string `json:"signature"`
}

// Validity windows for the vector keys. The classical parent was archived on
// 2026-12-01 and the hybrid objects on the 7th and 8th.
var (
	vectorClassicalFrom = time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
	vectorHybridIssued  = time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	vectorHybridFrom    = time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
)

func loadSignatureVectors(
	t *testing.T,
) (signatureVectors, *repository.SigningKeySet) {
	t.Helper()

	var vec signatureVectors

	data, err := os.ReadFile(
		filepath.Join("..", "testdata", "hybrid_signature_vectors.json"))
	test.Mustf(t, err, "read signature vectors")

	err = json.Unmarshal(data, &vec)
	test.Mustf(t, err, "unmarshal signature vectors")

	var classical, hybrid sigchain.KeySpec

	err = json.Unmarshal(vec.ClassicalKey.PublicJWK, &classical)
	test.Mustf(t, err, "unmarshal classical key")

	err = json.Unmarshal(vec.HybridKey.PrivateJWK, &hybrid)
	test.Mustf(t, err, "unmarshal hybrid key")

	const days = 24 * time.Hour

	var set repository.SigningKeySet

	set.Replace([]repository.SigningKey{
		{
			Spec:      &classical,
			IssuedAt:  vectorClassicalFrom,
			NotBefore: vectorClassicalFrom,
			NotAfter:  vectorClassicalFrom.Add(180 * days),
		},
		{
			Spec:      &hybrid,
			IssuedAt:  vectorHybridIssued,
			NotBefore: vectorHybridFrom,
			NotAfter:  vectorHybridFrom.Add(180 * days),
		},
	})

	return vec, &set
}

func TestSignatureRef(t *testing.T) {
	vec, _ := loadSignatureVectors(t)

	cases := map[string]struct {
		In   string
		Want string
	}{
		"no parent":         {In: "", Want: ""},
		"classical":         {In: testSignature, Want: testSignature},
		"classical vector":  {In: vec.ClassicalParent.Signature, Want: vec.ClassicalParent.Ref},
		"hybrid":            {In: vec.V1ChildOfClassical.Signature, Want: vec.V1ChildOfClassical.Ref},
		"hybrid ref":        {In: vec.V1ChildOfClassical.Ref, Want: vec.V1ChildOfClassical.Ref},
		"hybrid grandchild": {In: vec.V1ChildOfHybrid.Signature, Want: vec.V1ChildOfHybrid.Ref},
	}

	for name, c := range cases {
		got, err := repository.SignatureRef(c.In)
		test.Mustf(t, err, "%s: get ref", name)
		test.Equalf(t, c.Want, got, "%s: ref", name)
	}

	for _, bad := range []string{
		"v1.1", "garbage", "v3.1." + strings.Repeat("A", 43) + ".AAAA",
		"v1.ML-DSA-44-ES256.1b." + strings.Repeat("A", 64),
	} {
		_, err := repository.SignatureRef(bad)
		test.MustNotf(t, err, "ref of %q", bad)
	}
}

func TestSignatureSidecarKey(t *testing.T) {
	vec, _ := loadSignatureVectors(t)

	const key = "documents/8b1d0d6c-6d3f-4a6a-9a57-1f0a4a2f6f11/versions/0000000000000000002.json"

	want := key + ".VWnbV8MWgYj1nrG7cst1jSvvvf6AUKjINCXKnhqdSDiy74FmZnUVmENsFzT-YTVo.sig"

	got, err := repository.SignatureSidecarKey(key, vec.V1ChildOfClassical.Ref)
	test.Mustf(t, err, "get sidecar key from ref")
	test.Equalf(t, want, got, "sidecar key from ref")

	got, err = repository.SignatureSidecarKey(key, vec.V1ChildOfClassical.Signature)
	test.Mustf(t, err, "get sidecar key from signature")
	test.Equalf(t, want, got, "sidecar key from signature")

	test.Equalf(t, true, repository.IsSignatureSidecar(got),
		"a sidecar key must be recognised")
	test.Equalf(t, false, repository.IsSignatureSidecar(key),
		"an object key is not a sidecar key")

	_, err = repository.SignatureSidecarKey(key, vec.ClassicalParent.Signature)
	test.MustNotf(t, err, "a classical signature has no sidecar")

	_, err = repository.SignatureSidecarKey(key, "")
	test.MustNotf(t, err, "no signature, no sidecar")
}

// TestHybridSigningKeyJWK checks that a hybrid key is stored, served and
// archived as an AKP JWK.
func TestHybridSigningKeyJWK(t *testing.T) {
	vec, set := loadSignatureVectors(t)

	key := set.GetKeyByID("1b")
	test.NotNilf(t, key, "look up hybrid key")
	test.Equalf(t, true, key.Spec.IsHybrid(), "the key is a hybrid key")

	pub, err := repository.MarshalPublicSigningKey(*key)
	test.Mustf(t, err, "marshal public hybrid key")

	var got, want map[string]any

	test.Mustf(t, json.Unmarshal(pub, &got), "unmarshal public JWK")
	test.Mustf(t, json.Unmarshal(vec.HybridKey.PublicJWK, &want),
		"unmarshal wanted public JWK")

	// The vector has its own timestamps.
	want["iat"] = float64(key.IssuedAt.Unix())
	want["nbf"] = float64(key.NotBefore.Unix())
	want["exp"] = float64(key.NotAfter.Unix())

	test.EqualDiff(t, want, got, "public JWK of a hybrid key")

	_, hasPriv := got["priv"]
	test.Equalf(t, false, hasPriv, "the public JWK must not carry priv")

	// The stored form round trips, private key included.
	stored, err := json.Marshal(key)
	test.Mustf(t, err, "marshal hybrid key for storage")

	var back repository.SigningKey

	test.Mustf(t, json.Unmarshal(stored, &back), "unmarshal stored hybrid key")

	sig, err := sigchain.Sign(back.Spec, sigchain.VersionV1, []byte("{}"))
	test.Mustf(t, err, "sign with the stored hybrid key")
	test.Mustf(t, sig.Verify(key.Spec), "verify with the original key")
}

func FuzzArchiveSignatureParsing(f *testing.F) {
	keys := getTestKeys(f)
	time := time.Date(2023, 2, 10, 0, 0, 0, 0, time.UTC)

	key := keys.CurrentKey(time)
	test.NotNilf(f, key, "get current key")

	f.Add(testSignature)
	f.Add(badSignature)
	f.Add("v2.1234.asdiasdjasdijwqei")
	f.Add("")
	f.Add("4")
	f.Add("v1...")
	f.Add("v1.2..")
	f.Add("v1.2.vZr1mhSxTiT_LNBP4S8eXfGUrmazfdjVZRGWoV2bhYE.")
	f.Add("v1.ML-DSA-87-ES384.1b.VWnbV8MWgYj1nrG7cst1jSvvvf6AUKjINCXKnhqdSDiy74FmZnUVmENsFzT-YTVo")
	f.Add("v1.ML-DSA-87-ES384.1b.VWnbV8MWgYj1nrG7cst1jSvvvf6AUKjINCXKnhqdSDiy74FmZnUVmENsFzT-YTVo.AAAA")

	f.Fuzz(func(_ *testing.T, a string) {
		_, _ = repository.SignatureRef(a)
		_, _ = repository.SignatureSidecarKey("key", a)

		s, err := sigchain.Parse(a)
		if err != nil {
			return
		}

		_ = s.Verify(key.Spec)
	})
}
