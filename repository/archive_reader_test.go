package repository_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/prometheus/client_golang/prometheus"
	itest "github.com/ttab/elephant-repository/internal/test"
	"github.com/ttab/elephant-repository/repository"
	"github.com/ttab/elephantine"
	"github.com/ttab/elephantine/test"
	"github.com/ttab/hybridsig/sigchain"
)

// archiveBucket is an archive bucket that a test writes to directly, to stand
// in for objects that were, or will be, written by some release of the
// archiver.
type archiveBucket struct {
	t      *testing.T
	s3     *s3.Client
	bucket string
}

func newArchiveBucket(t *testing.T) *archiveBucket {
	t.Helper()

	instrumentation, err := elephantine.NewHTTPClientInstrumentation(
		prometheus.NewRegistry())
	test.Mustf(t, err, "set up HTTP client instrumentation")

	env := itest.SetUpBackingServices(t, instrumentation, true)

	return &archiveBucket{
		t:      t,
		s3:     env.S3,
		bucket: env.Bucket,
	}
}

// Put stores an object, with signature metadata if it is given any.
func (b *archiveBucket) Put(key string, body string, metaSignature string) {
	b.t.Helper()

	input := s3.PutObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(key),
		Body:   strings.NewReader(body),
	}

	if metaSignature != "" {
		input.Metadata = map[string]string{
			repository.MetaSignature: metaSignature,
		}
	}

	_, err := b.s3.PutObject(b.t.Context(), &input)
	test.Mustf(b.t, err, "put object %s", key)
}

// PutClassical stores an object the way it is stored with a classical
// signature: the whole signature string in the object metadata.
func (b *archiveBucket) PutClassical(key string, body string, signature string) {
	b.t.Helper()

	b.Put(key, body, signature)
}

// PutHybrid stores an object the way it is stored with a hybrid signature:
// the sidecar with the whole signature string first, then the object with the
// ref in its metadata.
func (b *archiveBucket) PutHybrid(key string, body string, signature string) {
	b.t.Helper()

	ref, err := repository.SignatureRef(signature)
	test.Mustf(b.t, err, "get signature ref")

	sidecarKey, err := repository.SignatureSidecarKey(key, ref)
	test.Mustf(b.t, err, "get sidecar key")

	b.Put(sidecarKey, signature, "")
	b.Put(key, body, ref)
}

func (b *archiveBucket) Exists(key string) bool {
	b.t.Helper()

	return objectExists(b.t, b.s3, b.bucket, key)
}

func objectExists(
	t *testing.T, client *s3.Client, bucket string, key string,
) bool {
	t.Helper()

	_, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})

	var apiErr smithy.APIError

	if errors.As(err, &apiErr) &&
		(apiErr.ErrorCode() == "NotFound" || apiErr.ErrorCode() == "NoSuchKey") {
		return false
	}

	test.Mustf(t, err, "check if object %s exists", key)

	return true
}

func listObjectKeys(
	t *testing.T, client *s3.Client, bucket string, prefix string,
) []string {
	t.Helper()

	var keys []string

	paginator := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix),
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(t.Context())
		test.Mustf(t, err, "list objects under %s", prefix)

		for _, o := range page.Contents {
			keys = append(keys, *o.Key)
		}
	}

	return keys
}

func readObject(
	ctx context.Context, client *s3.Client, bucket string, key string,
) (_ []byte, _ map[string]string, outErr error) {
	res, err := client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("get object: %w", err)
	}

	defer elephantine.Close("object body", res.Body, &outErr)

	data, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, nil, fmt.Errorf("read object: %w", err)
	}

	return data, res.Metadata, nil
}

// TestArchiveReaderLegacy reads a chain of objects that the implementation
// before hybridsig wrote, with the keys as it stored them.
func TestArchiveReaderLegacy(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	t.Parallel()

	legacy, keys := loadLegacyArchive(t)
	bucket := newArchiveBucket(t)

	reader := repository.NewArchiveReader(repository.ArchiveReaderOptions{
		S3:          bucket.s3,
		Bucket:      bucket.bucket,
		SigningKeys: keys,
	})

	ctx := t.Context()
	parent := ""

	for i, o := range legacy.Objects {
		bucket.PutClassical(o.Key, o.Body, o.Signature)

		dv, sig, err := reader.ReadDocumentVersion(ctx, o.Key, &parent)
		test.Mustf(t, err, "read legacy version %s", o.Key)
		test.Equalf(t, o.Signature, sig, "signature of %s", o.Key)
		test.Equalf(t, int64(i+1), dv.Version, "version of %s", o.Key)

		test.Equalf(t, 0, len(listObjectKeys(t, bucket.s3, bucket.bucket, o.Key+".")),
			"a classical object has no sidecar")

		parent = sig
	}

	// The chain is still checked: version 3 is not a child of version 1.
	_, _, err := reader.ReadDocumentVersion(ctx,
		legacy.Objects[2].Key, &legacy.Objects[0].Signature)
	test.MustNotf(t, err, "a legacy object with the wrong parent")

	// And so is the content.
	tamperedKey := legacy.Objects[0].Key + ".tampered"

	bucket.PutClassical(tamperedKey,
		strings.Replace(legacy.Objects[0].Body, "Legacy", "Legacy!", 1),
		legacy.Objects[0].Signature)

	_, _, err = reader.ReadDocumentVersion(ctx, tamperedKey, nil)
	test.MustNotf(t, err, "a tampered legacy object")
}

// TestArchiveReaderHybrid reads a chain that crosses the cutover from
// classical to hybrid signatures, using the hybridsig test vectors: a
// classical object, a hybrid child of it, and a hybrid child of that one.
// Then it checks that every way of separating a hybrid object from its
// signature fails verification.
func TestArchiveReaderHybrid(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	t.Parallel()

	vec, keys := loadSignatureVectors(t)
	bucket := newArchiveBucket(t)

	reader := repository.NewArchiveReader(repository.ArchiveReaderOptions{
		S3:          bucket.s3,
		Bucket:      bucket.bucket,
		SigningKeys: keys,
	})

	ctx := t.Context()

	const (
		key1 = "chain/0000000000000000001.json"
		key2 = "chain/0000000000000000002.json"
		key3 = "chain/0000000000000000003.json"
	)

	classical := vec.ClassicalParent
	child := vec.V1ChildOfClassical
	grandchild := vec.V1ChildOfHybrid

	bucket.PutClassical(key1, classical.Body, classical.Signature)
	bucket.PutHybrid(key2, child.Body, child.Signature)
	bucket.PutHybrid(key3, grandchild.Body, grandchild.Signature)

	t.Run("Chain", func(t *testing.T) {
		noParent := ""

		_, sig1, err := reader.ReadDocumentVersion(ctx, key1, &noParent)
		test.Mustf(t, err, "read the classical object")
		test.Equalf(t, classical.Signature, sig1, "classical signature")

		// A hybrid child whose parent is classical.
		dv2, sig2, err := reader.ReadDocumentVersion(ctx, key2, &sig1)
		test.Mustf(t, err, "read the hybrid child of the classical object")
		test.Equalf(t, child.Signature, sig2,
			"the reader returns the whole hybrid signature")
		test.Equalf(t, classical.Signature, dv2.ParentSignature,
			"a hybrid child embeds the whole classical parent signature")

		// A hybrid child whose parent is hybrid.
		dv3, sig3, err := reader.ReadDocumentVersion(ctx, key3, &sig2)
		test.Mustf(t, err, "read the hybrid child of the hybrid object")
		test.Equalf(t, grandchild.Signature, sig3,
			"the reader returns the whole hybrid signature")
		test.Equalf(t, child.Ref, dv3.ParentSignature,
			"a hybrid child embeds the ref of a hybrid parent")

		// The parent can be given by ref as well.
		_, _, err = reader.ReadDocumentVersion(ctx, key3, &child.Ref)
		test.Mustf(t, err, "read with the parent given by ref")

		// The metadata holds the ref, and the sidecar the signature.
		_, meta, err := readObject(ctx, bucket.s3, bucket.bucket, key3)
		test.Mustf(t, err, "read object metadata")
		test.Equalf(t, grandchild.Ref, meta[repository.MetaSignature],
			"object metadata")

		// The chain is checked for hybrid objects too.
		_, _, err = reader.ReadDocumentVersion(ctx, key3, &sig1)
		test.MustNotf(t, err, "a hybrid object with the wrong parent")

		_, _, err = reader.ReadDocumentVersion(ctx, key2, &noParent)
		test.MustNotf(t, err, "a hybrid object that should have no parent")

		_, _, err = reader.ReadDocumentVersion(ctx, key2, &sig3)
		test.MustNotf(t, err, "a hybrid object with a later object as parent")
	})

	// mustFail reads the object without a parent check, so that what fails
	// is the verification of the object itself.
	mustFail := func(t *testing.T, key string, wantErr string) {
		t.Helper()

		dv, sig, err := reader.ReadDocumentVersion(ctx, key, nil)
		if err == nil {
			t.Fatalf("read of %s must fail, got version %d and signature %q",
				key, dv.Version, sig)
		}

		if !strings.Contains(err.Error(), wantErr) {
			t.Fatalf("read of %s: expected an error containing %q, got: %v",
				key, wantErr, err)
		}
	}

	sidecar := func(t *testing.T, key string, ref string) string {
		t.Helper()

		sk, err := repository.SignatureSidecarKey(key, ref)
		test.Mustf(t, err, "get sidecar key")

		return sk
	}

	t.Run("MissingSidecar", func(t *testing.T) {
		const key = "tamper/missing.json"

		bucket.Put(key, child.Body, child.Ref)

		mustFail(t, key, "get signature sidecar from S3")
	})

	t.Run("RemovedSidecar", func(t *testing.T) {
		const key = "tamper/removed.json"

		bucket.PutHybrid(key, child.Body, child.Signature)

		_, _, err := reader.ReadDocumentVersion(ctx, key, nil)
		test.Mustf(t, err, "read before the sidecar is removed")

		_, err = bucket.s3.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: aws.String(bucket.bucket),
			Key:    aws.String(sidecar(t, key, child.Ref)),
		})
		test.Mustf(t, err, "remove sidecar")

		mustFail(t, key, "get signature sidecar from S3")
	})

	t.Run("SwappedSidecar", func(t *testing.T) {
		const key = "tamper/swapped.json"

		// The sidecar of the object holds the valid signature of
		// another object.
		bucket.Put(sidecar(t, key, child.Ref), grandchild.Signature, "")
		bucket.Put(key, child.Body, child.Ref)

		mustFail(t, key, "does not match the signature ref")
	})

	t.Run("SidecarMismatchedToMetadataRef", func(t *testing.T) {
		const key = "tamper/metadata.json"

		// The metadata is changed to name the signature of another
		// object, and that signature is there to be found. It is a
		// valid signature, but not of this content.
		bucket.PutHybrid(key, child.Body, child.Signature)
		bucket.Put(sidecar(t, key, grandchild.Ref), grandchild.Signature, "")
		bucket.Put(key, child.Body, grandchild.Ref)

		mustFail(t, key, "object does not match the signature")
	})

	t.Run("MetadataRefWithoutItsSidecar", func(t *testing.T) {
		const key = "tamper/metadata-only.json"

		// The metadata names another signature, the sidecar that is
		// there belongs to the original one.
		bucket.PutHybrid(key, child.Body, child.Signature)
		bucket.Put(key, child.Body, grandchild.Ref)

		mustFail(t, key, "get signature sidecar from S3")
	})

	t.Run("TamperedContent", func(t *testing.T) {
		const key = "tamper/content.json"

		bucket.PutHybrid(key, child.Body, child.Signature)
		bucket.Put(key,
			strings.Replace(child.Body, `"version":2`, `"version":9`, 1),
			child.Ref)

		mustFail(t, key, "object does not match the signature")
	})

	t.Run("TamperedSidecarSignature", func(t *testing.T) {
		const key = "tamper/signature.json"

		// Same ref, but the signature is that of another ref.
		forged := child.Ref + grandchild.Signature[len(grandchild.Ref):]

		bucket.Put(sidecar(t, key, child.Ref), forged, "")
		bucket.Put(key, child.Body, child.Ref)

		mustFail(t, key, "verify signature")
	})

	t.Run("ClassicalSignatureInSidecar", func(t *testing.T) {
		const key = "tamper/classical-sidecar.json"

		bucket.Put(sidecar(t, key, child.Ref), classical.Signature, "")
		bucket.Put(key, child.Body, child.Ref)

		mustFail(t, key, "does not match the signature ref")
	})

	t.Run("GarbageInSidecar", func(t *testing.T) {
		const key = "tamper/garbage.json"

		bucket.Put(sidecar(t, key, child.Ref), child.Signature+"\n", "")
		bucket.Put(key, child.Body, child.Ref)

		mustFail(t, key, "invalid signature sidecar")
	})

	t.Run("OversizedSidecar", func(t *testing.T) {
		const key = "tamper/oversized.json"

		bucket.Put(sidecar(t, key, child.Ref),
			child.Signature+strings.Repeat("A", 64*1024), "")
		bucket.Put(key, child.Body, child.Ref)

		mustFail(t, key, "signature sidecar is too large")
	})

	t.Run("KeyIDChangedAfterSigning", func(t *testing.T) {
		const key = "tamper/kid.json"

		// The key ID is part of what a hybrid signature signs.
		test.Equalf(t, 1, len(vec.Invalid), "expected one invalid vector")

		forged := vec.Invalid[0].Signature

		forgedSig, err := sigchain.Parse(forged)
		test.Mustf(t, err, "parse forged signature")

		// Make the changed key ID resolve to the very same key.
		original := keys.GetKeyByID("1b")
		test.NotNilf(t, original, "look up the hybrid key")

		renamed := *original
		renamed.Spec = sigchain.NewKeySpec(forgedSig.KeyID, original.Spec.Key)

		var withRenamed repository.SigningKeySet

		withRenamed.Replace(append(
			[]repository.SigningKey{renamed}, keys.Keys...))

		renamedReader := repository.NewArchiveReader(
			repository.ArchiveReaderOptions{
				S3:          bucket.s3,
				Bucket:      bucket.bucket,
				SigningKeys: &withRenamed,
			})

		bucket.PutHybrid(key, child.Body, forged)

		_, _, err = renamedReader.ReadDocumentVersion(ctx, key, nil)
		test.MustNotf(t, err, "a signature with a changed key ID")

		if !strings.Contains(err.Error(), "verify signature") {
			t.Fatalf("expected a signature verification error, got: %v", err)
		}

		mustFail(t, key, "unknown signing key")
	})

	t.Run("HybridSignatureNamingClassicalKey", func(t *testing.T) {
		const key = "tamper/key-type.json"

		// A key type mismatch is an error, never a fallback.
		forged := strings.Replace(child.Signature, ".1b.", ".1a.", 1)

		bucket.PutHybrid(key, child.Body, forged)

		mustFail(t, key, "verify signature")
	})

	t.Run("ClassicalSignatureNamingHybridKey", func(t *testing.T) {
		const key = "tamper/key-type-classical.json"

		forged := strings.Replace(classical.Signature, ".1a.", ".1b.", 1)

		bucket.PutClassical(key, classical.Body, forged)

		mustFail(t, key, "verify signature")
	})

	t.Run("ObjectWithoutSignature", func(t *testing.T) {
		const key = "tamper/no-signature.json"

		bucket.Put(key, child.Body, "")

		mustFail(t, key, "invalid object signature")
	})

	t.Run("KeyNotValidAtArchivedTime", func(t *testing.T) {
		const key = "tamper/early.json"

		// A correctly signed object that claims to have been archived
		// before its hybrid key was valid.
		body := `{"uuid":"8b1d0d6c-6d3f-4a6a-9a57-1f0a4a2f6f11",` +
			`"version":2,"archived":"2026-12-06T10:00:00Z"}`

		hybridKey := keys.GetKeyByID("1b")
		test.NotNilf(t, hybridKey, "look up the hybrid key")

		sig, err := sigchain.Sign(
			hybridKey.Spec, sigchain.VersionV1, []byte(body))
		test.Mustf(t, err, "sign early object")

		bucket.PutHybrid(key, body, sig.String())

		mustFail(t, key, "signing key was not valid at the time of archiving")
	})

	t.Run("V2SignatureOnArchiveObject", func(t *testing.T) {
		const key = "tamper/v2.json"

		hybridKey := keys.GetKeyByID("1b")
		test.NotNilf(t, hybridKey, "look up the hybrid key")

		// Archive objects are signed as stored, which is v1.
		sig, err := sigchain.Sign(
			hybridKey.Spec, sigchain.VersionV2, []byte(child.Body))
		test.Mustf(t, err, "sign as v2")

		bucket.PutHybrid(key, child.Body, sig.String())

		mustFail(t, key, "unsupported signature version")
	})

	t.Run("RawEvents", func(t *testing.T) {
		eventKey := func(id int64) string {
			return fmt.Sprintf("events/%020d.json", id)
		}

		bucket.PutClassical(eventKey(1), classical.Body, classical.Signature)
		bucket.PutHybrid(eventKey(2), child.Body, child.Signature)
		bucket.Put(eventKey(3), grandchild.Body, grandchild.Ref)

		raw, err := reader.ReadEventRaw(ctx, 1)
		test.Mustf(t, err, "read classical raw event")
		test.Equalf(t, classical.Signature, raw.Signature,
			"signature of classical raw event")
		test.Equalf(t, classical.Body, string(raw.Data),
			"data of classical raw event")

		// The batches carry the whole signature of every event.
		raw, err = reader.ReadEventRaw(ctx, 2)
		test.Mustf(t, err, "read hybrid raw event")
		test.Equalf(t, child.Signature, raw.Signature,
			"signature of hybrid raw event")
		test.Equalf(t, child.Body, string(raw.Data),
			"data of hybrid raw event")

		_, err = reader.ReadEventRaw(ctx, 3)
		test.MustNotf(t, err, "a hybrid raw event without its sidecar")
	})

	t.Run("GenerationEventListing", func(t *testing.T) {
		hybridKey := keys.GetKeyByID("1b")
		test.NotNilf(t, hybridKey, "look up the hybrid key")

		const count = 5

		for id := int64(1); id <= count; id++ {
			body, err := json.Marshal(repository.ArchivedGenerationEvent{
				ID:       id,
				Event:    "created",
				Archived: vectorHybridFrom.Add(1),
			})
			test.Mustf(t, err, "marshal generation event")

			sig, err := sigchain.Sign(
				hybridKey.Spec, sigchain.VersionV1, body)
			test.Mustf(t, err, "sign generation event")

			bucket.PutHybrid(
				fmt.Sprintf("generations/events/%020d.json", id),
				string(body), sig.String())
		}

		test.Equalf(t, 2*count,
			len(listObjectKeys(t, bucket.s3, bucket.bucket, "generations/events/")),
			"every event has a sidecar beside it")

		// The sidecars are skipped, and don't count against the limit.
		for _, c := range []struct {
			After int64
			Limit int32
			Want  []int64
		}{
			{After: 0, Limit: 100, Want: []int64{1, 2, 3, 4, 5}},
			{After: 0, Limit: 3, Want: []int64{1, 2, 3}},
			{After: 2, Limit: 2, Want: []int64{3, 4}},
			{After: 4, Limit: 1, Want: []int64{5}},
			{After: 5, Limit: 10, Want: nil},
		} {
			events, err := reader.ReadGenerationEvents(ctx, c.After, c.Limit)
			test.Mustf(t, err, "read generation events after %d", c.After)

			var got []int64

			for _, e := range events {
				got = append(got, e.ID)
			}

			test.EqualDiff(t, c.Want, got,
				"generation events after %d, limit %d", c.After, c.Limit)
		}
	})

	// Nothing above may have changed the valid chain.
	_, _, err := reader.ReadDocumentVersion(ctx, key3, &child.Signature)
	test.Mustf(t, err, "read the valid chain again")

	test.Equalf(t, true, bucket.Exists(sidecar(t, key2, child.Ref)),
		"the sidecar of the hybrid child is where the reader looks")

	test.Equalf(t, false, bytes.Contains(
		[]byte(grandchild.Body), []byte(child.Signature)),
		"a hybrid child must not embed the whole signature of its parent")
}

func putSidecar(t *testing.T, tc TestContext, key string, signature string) {
	t.Helper()

	_, err := tc.Env.S3.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket:      aws.String(tc.Env.Bucket),
		Key:         aws.String(key),
		Body:        strings.NewReader(signature),
		ContentType: aws.String("text/plain"),
	})
	test.Mustf(t, err, "put sidecar %s", key)
}
