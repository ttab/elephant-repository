package repository_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/ttab/elephant-api/repository"
	itest "github.com/ttab/elephant-repository/internal/test"
	"github.com/ttab/elephant-repository/postgres"
	repo "github.com/ttab/elephant-repository/repository"
	elephantrpc "github.com/ttab/elephantine/rpc"
	"github.com/ttab/elephantine/test"
	"github.com/ttab/hybridsig/sigchain"
)

func statusKey(docUUID string, name string, id int64) string {
	return fmt.Sprintf("documents/%s/statuses/%s/%019d.json", docUUID, name, id)
}

// storedSignature checks how the signature of the object at key is stored,
// and returns it parsed. A classical signature is whole in the object
// metadata, with no sidecar. A hybrid signature has its ref in the metadata
// and the whole string in the sidecar.
func storedSignature(
	t *testing.T, tc TestContext, key string, signature string,
) *sigchain.Signature {
	t.Helper()

	parsed, err := sigchain.Parse(signature)
	test.Mustf(t, err, "parse signature of %s", key)

	_, meta, err := readObject(t.Context(), tc.Env.S3, tc.Env.Bucket, key)
	test.Mustf(t, err, "read %s", key)

	sidecars := listObjectKeys(t, tc.Env.S3, tc.Env.Bucket, key+".")

	if !parsed.IsHybrid() {
		test.Equalf(t, signature, meta[repo.MetaSignature],
			"metadata of classical object %s", key)
		test.Equalf(t, 0, len(sidecars),
			"a classical object has no sidecar: %s", key)

		return parsed
	}

	test.Equalf(t, parsed.Ref(), meta[repo.MetaSignature],
		"the metadata of hybrid object %s holds the ref", key)

	sidecarKey, err := repo.SignatureSidecarKey(key, parsed.Ref())
	test.Mustf(t, err, "get sidecar key of %s", key)

	test.EqualDiff(t, []string{sidecarKey}, sidecars,
		"hybrid object %s has exactly one sidecar", key)

	data, _, err := readObject(t.Context(), tc.Env.S3, tc.Env.Bucket, sidecarKey)
	test.Mustf(t, err, "read sidecar of %s", key)
	test.Equalf(t, signature, string(data),
		"the sidecar of %s holds the whole signature, and nothing else", key)

	return parsed
}

// TestArchiveHybridCutover takes an archive through the cutover from
// classical to hybrid signatures, the way a deployment goes through it:
//
//  1. the setting is off, and objects get classical signatures;
//  2. the setting is turned on: a hybrid key is generated beside the EC key,
//     but isn't used during its heads-up period;
//  3. the hybrid key becomes current: new objects get hybrid signatures, with
//     their sidecars, on top of the classical ones.
//
// It then verifies the chains across the cutover, and takes the document
// through delete, restore and purge, which read and move every object.
func TestArchiveHybridCutover(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	t.Parallel()

	logger := slog.New(test.NewLogHandler(t, slog.LevelError))

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunEventlogBuilder: true,
	})

	client := tc.DocumentsClient(t,
		itest.StandardClaims(t,
			"doc_read doc_write doc_delete doc_restore doc_purge"))

	ctx := t.Context()

	const (
		docUUID = "c1a2e0a6-54a5-43a3-9d7a-0b6f3f0c6b31"
		docURI  = "article://test/cutover"
	)

	doc := baseDocument(docUUID, docURI)

	// writeVersion writes a new version, sets it as usable, and waits for
	// both to have been archived.
	writeVersion := func(version int64) {
		t.Helper()

		doc.Title = fmt.Sprintf("Version %d", version)

		res, err := client.Update(ctx, &repository.UpdateRequest{
			Uuid:     docUUID,
			Document: doc,
			Status: []*repository.StatusUpdate{
				{Name: "usable"},
			},
		})
		test.Mustf(t, err, "write version %d", version)
		test.Equalf(t, version, res.Version, "written version")

		// The objects are written before the transaction that records
		// them as archived commits, and are removed again if it
		// doesn't. So wait for the position of the eventlog archiver
		// to pass the event of the status, which is the later of the
		// two, before anything stops the archiver.
		eventually(t, fmt.Sprintf("version %d to be archived", version),
			func() error {
				data, _, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket,
					statusKey(docUUID, "usable", version))
				if err != nil {
					return err
				}

				var stat repo.ArchivedDocumentStatus

				err = json.Unmarshal(data, &stat)
				if err != nil {
					return fmt.Errorf("unmarshal status: %w", err)
				}

				state, err := postgres.New(tc.DB).GetEventlogArchiver(ctx, 1)
				if err != nil {
					return fmt.Errorf("get archiver position: %w", err)
				}

				if state.Position < stat.EventID {
					return fmt.Errorf("archiver is at event %d, want %d",
						state.Position, stat.EventID)
				}

				return nil
			})
	}

	// Phase 1: the setting is off. The archiver generates an EC key and
	// signs with it.
	stop := tc.StartArchiver(t, false)

	writeVersion(1)

	served, _ := servedSigningKeys(t, tc)
	test.Equalf(t, 1, len(served), "one signing key to start with")
	test.Equalf(t, true, strings.Contains(served["1"], `"kty":"EC"`),
		"the first key is an EC key when the setting is off: %s", served["1"])

	stop()

	// Phase 2: the setting is turned on. The EC key is due for
	// replacement at once, though it has months left.
	stop = tc.StartArchiver(t, true)

	var hybridJWK string

	eventually(t, "the hybrid key", func() error {
		served, _ := servedSigningKeys(t, tc)

		if len(served) != 2 {
			return fmt.Errorf("%d signing keys", len(served))
		}

		hybridJWK = served["2"]

		return nil
	})

	var jwk struct {
		KeyType   string `json:"kty"`
		Algorithm string `json:"alg"`
		KeyID     string `json:"kid"`
		PublicKey string `json:"pub"`
		Private   string `json:"priv"`
		NotBefore int64  `json:"nbf"`
		Expires   int64  `json:"exp"`
	}

	test.Mustf(t, json.Unmarshal([]byte(hybridJWK), &jwk), "unmarshal hybrid JWK")
	test.Equalf(t, "AKP", jwk.KeyType, "key type of the new key")
	test.Equalf(t, sigchain.SuiteMLDSA87ES384, jwk.Algorithm, "algorithm")
	test.Equalf(t, "2", jwk.KeyID, "the key ID counter carries on")
	test.Equalf(t, 3586, len(jwk.PublicKey), "public key length")
	test.Equalf(t, "", jwk.Private, "no private key is served")

	headsUp := time.Until(time.Unix(jwk.NotBefore, 0))
	if headsUp < 47*time.Hour || headsUp > 49*time.Hour {
		t.Fatalf("the hybrid key must get a two day heads-up, got %s", headsUp)
	}

	eventually(t, "the archived hybrid key", func() error {
		data, _, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket,
			"signing-keys/2.json")
		if err != nil {
			return err
		}

		if string(data) != hybridJWK {
			t.Fatalf("archived hybrid key: got %s, want %s", data, hybridJWK)
		}

		return nil
	})

	// The hybrid key is not current yet, so this is a classical object.
	writeVersion(2)

	stop()

	// Another replica, or a restart, changes nothing: one hybrid key is
	// enough. And the setting only starts the cutover, without it there
	// is still no way back to EC keys once a hybrid key exists.
	for _, hybrid := range []bool{true, false} {
		opts := tc.archiverOptions
		opts.HybridSignatures = hybrid
		opts.MetricsRegisterer = prometheus.NewRegistry()

		archiver, err := repo.NewArchiver(opts)
		test.Mustf(t, err, "create archiver")
		test.Mustf(t, archiver.EnsureSigningKeys(ctx), "ensure signing keys")
	}

	served, _ = servedSigningKeys(t, tc)
	test.Equalf(t, 2, len(served), "no further key must have been generated")

	// Phase 3: the hybrid key becomes current. We cannot wait two days for
	// key 2, so a hybrid key that is valid now stands in for it. It is
	// stored exactly as the archiver stores the ones it generates.
	insertHybridKey(t, tc.DB, "3", time.Now().Add(-time.Minute))

	stop = tc.StartArchiver(t, true)

	// A hybrid child of a classical parent, then a hybrid child of that.
	writeVersion(3)
	writeVersion(4)

	served, keys := servedSigningKeys(t, tc)
	test.Equalf(t, 3, len(served), "no further key must have been generated")

	reader := repo.NewArchiveReader(repo.ArchiveReaderOptions{
		S3:          tc.Env.S3,
		Bucket:      tc.Env.Bucket,
		SigningKeys: keys,
	})

	wantHybrid := map[int64]bool{1: false, 2: false, 3: true, 4: true}
	wantKey := map[int64]string{1: "1", 2: "1", 3: "3", 4: "3"}

	var (
		versionSigs = map[int64]string{}
		lastEvent   int64
		parent      string
		q           = postgres.New(tc.DB)
	)

	for version := int64(1); version <= 4; version++ {
		key := versionKey(docUUID, version)

		dv, sig, err := reader.ReadDocumentVersion(ctx, key, &parent)
		test.Mustf(t, err, "read and verify version %d", version)

		parsed := storedSignature(t, tc, key, sig)

		test.Equalf(t, wantHybrid[version], parsed.IsHybrid(),
			"kind of signature of version %d", version)
		test.Equalf(t, wantKey[version], parsed.KeyID,
			"signing key of version %d", version)

		// What a child embeds is the ref of its parent: all of a
		// classical signature, a hybrid one without its last segment.
		parentRef, err := repo.SignatureRef(parent)
		test.Mustf(t, err, "ref of parent signature")
		test.Equalf(t, parentRef, dv.ParentSignature,
			"parent signature of version %d", version)

		// The database holds the whole signature.
		row, err := q.GetFullVersion(ctx, postgres.GetFullVersionParams{
			UUID:    dv.UUID,
			Version: version,
		})
		test.Mustf(t, err, "get version %d from the database", version)
		test.Equalf(t, sig, row.Signature.String,
			"signature of version %d in the database", version)

		versionSigs[version] = sig
		lastEvent = max(lastEvent, dv.EventID)
		parent = sig
	}

	test.Equalf(t, versionSigs[2], mustVersion(t, reader, docUUID, 3).ParentSignature,
		"the first hybrid version embeds the whole classical signature of its parent")

	if strings.Contains(
		mustVersion(t, reader, docUUID, 4).ParentSignature, versionSigs[3],
	) || len(mustVersion(t, reader, docUUID, 4).ParentSignature) > 100 {
		t.Fatal("a hybrid child must embed the ref of its hybrid parent, " +
			"not the whole signature")
	}

	// The statuses form a chain of their own, across the same cutover.
	parent = ""

	for id := int64(1); id <= 4; id++ {
		key := statusKey(docUUID, "usable", id)

		stat, sig, err := reader.ReadDocumentStatus(ctx, key, &parent)
		test.Mustf(t, err, "read and verify status %d", id)

		parsed := storedSignature(t, tc, key, sig)

		test.Equalf(t, wantHybrid[id], parsed.IsHybrid(),
			"kind of signature of status %d", id)

		lastEvent = max(lastEvent, stat.EventID)
		parent = sig
	}

	// The eventlog chain names the signature of every version and status.
	// Once it continues with hybrid signatures it vouches for all the
	// classical objects before the cutover.
	parent = ""

	var hybridEvents, classicalEvents int

	for id := int64(1); id <= lastEvent; id++ {
		var (
			evt *repo.ArchivedEventlogItem
			sig string
		)

		eventually(t, "archived event", func() error {
			e, s, err := reader.ReadEvent(ctx, id, &parent)

			evt, sig = e, s

			return err
		})

		parsed := storedSignature(t, tc,
			fmt.Sprintf("events/%020d.json", id), sig)

		if parsed.IsHybrid() {
			hybridEvents++
		} else {
			classicalEvents++

			test.Equalf(t, 0, hybridEvents,
				"no classical event may follow a hybrid one")
		}

		if evt.Event.Event == repo.TypeDocumentVersion {
			ref, err := repo.SignatureRef(versionSigs[evt.Event.Version])
			test.Mustf(t, err, "ref of version signature")
			test.Equalf(t, ref, evt.ObjectSignature,
				"event %d names the signature of version %d by ref",
				id, evt.Event.Version)
		}

		raw, err := reader.ReadEventRaw(ctx, id)
		test.Mustf(t, err, "read raw event %d", id)
		test.Equalf(t, sig, raw.Signature,
			"the batches get the whole signature of event %d", id)

		parent = sig
	}

	if hybridEvents == 0 || classicalEvents == 0 {
		t.Fatalf("the eventlog chain must cross the cutover, "+
			"got %d classical and %d hybrid events",
			classicalEvents, hybridEvents)
	}

	// Tampering with what the archiver wrote is detected: without its
	// sidecar a hybrid object does not verify, and it is not skipped.
	hybridSig, err := sigchain.Parse(versionSigs[3])
	test.Mustf(t, err, "parse hybrid signature")

	sidecarKey, err := repo.SignatureSidecarKey(
		versionKey(docUUID, 3), hybridSig.Ref())
	test.Mustf(t, err, "get sidecar key")

	_, err = tc.Env.S3.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(tc.Env.Bucket),
		Key:    aws.String(sidecarKey),
	})
	test.Mustf(t, err, "remove sidecar")

	_, _, err = reader.ReadDocumentVersion(ctx, versionKey(docUUID, 3), nil)
	test.MustNotf(t, err, "a hybrid version without its sidecar")

	// Swap in the valid sidecar of version 4.
	putSidecar(t, tc, sidecarKey, versionSigs[4])

	_, _, err = reader.ReadDocumentVersion(ctx, versionKey(docUUID, 3), nil)
	test.MustNotf(t, err, "a hybrid version with the sidecar of another")

	putSidecar(t, tc, sidecarKey, versionSigs[3])

	_, _, err = reader.ReadDocumentVersion(ctx, versionKey(docUUID, 3), nil)
	test.Mustf(t, err, "read version 3 with its sidecar back")

	// Delete: every object moves, and its sidecar with it.
	_, err = client.Delete(ctx, &repository.DeleteDocumentRequest{
		Uuid: docUUID,
	})
	test.Mustf(t, err, "delete article")

	record := waitForDeleteRecord(ctx, t, client, docUUID,
		func(rec *repository.DeleteRecord) bool {
			return rec.Finalised != ""
		})

	docPrefix := "documents/" + docUUID + "/"
	deletedPrefix := fmt.Sprintf("deleted/%s/%019d/", docUUID, record.Id)

	test.Equalf(t, 0,
		len(listObjectKeys(t, tc.Env.S3, tc.Env.Bucket, docPrefix)),
		"nothing must be left under the document prefix")

	// Two hybrid versions, two hybrid statuses and the delete manifest.
	test.Equalf(t, 5, countSidecars(t, tc, deletedPrefix),
		"sidecars under the deleted prefix")

	manifest, manifestSig, err := reader.ReadDeleteManifest(
		ctx, deletedPrefix+"manifest.json")
	test.Mustf(t, err, "read and verify the delete manifest")
	test.Equalf(t, int64(4), manifest.LastVersion, "last version in manifest")

	storedSignature(t, tc, deletedPrefix+"manifest.json", manifestSig)

	parent = ""

	for version := int64(1); version <= 4; version++ {
		key := deletedPrefix + strings.TrimPrefix(
			versionKey(docUUID, version), docPrefix)

		_, sig, err := reader.ReadDocumentVersion(ctx, key, &parent)
		test.Mustf(t, err, "read and verify moved version %d", version)
		test.Equalf(t, versionSigs[version], sig,
			"signature of moved version %d", version)

		parent = sig
	}

	// Restore: reads every version and status back through the reader,
	// across the cutover, and checks each against its event.
	eventually(t, "restore to start", func() error {
		_, err := client.Restore(ctx, &repository.RestoreRequest{
			Uuid:           docUUID,
			DeleteRecordId: record.Id,
		})

		return err
	})

	eventually(t, "the restored document", func() error {
		res, err := client.Get(ctx, &repository.GetDocumentRequest{
			Uuid: docUUID,
		})
		if err != nil {
			return err
		}

		if res.Version != 4 || res.Document.Title != "Version 4" {
			t.Fatalf("restored document: version %d, title %q",
				res.Version, res.Document.Title)
		}

		return nil
	})

	// The restored versions are archived again, as a new chain.
	eventually(t, "the restored versions to be archived", func() error {
		if !objectExists(t, tc.Env.S3, tc.Env.Bucket, versionKey(docUUID, 4)) {
			return errors.New("not archived yet")
		}

		return nil
	})

	_, _, err = reader.ReadDocumentVersion(ctx, versionKey(docUUID, 4), nil)
	test.Mustf(t, err, "read and verify the rearchived version")

	// Purge: the sidecars go with their objects.
	_, err = client.Purge(ctx, &repository.PurgeRequest{
		Uuid:           docUUID,
		DeleteRecordId: record.Id,
	})
	test.Mustf(t, err, "purge deleted document")

	waitForDeleteRecord(ctx, t, client, docUUID,
		func(rec *repository.DeleteRecord) bool {
			return rec.Purged != ""
		})

	test.Equalf(t, 0,
		len(listObjectKeys(t, tc.Env.S3, tc.Env.Bucket, deletedPrefix)),
		"a purge must remove the sidecars with the objects")

	stop()
}

func mustVersion(
	t *testing.T, reader *repo.ArchiveReader, docUUID string, version int64,
) *repo.ArchivedDocumentVersion {
	t.Helper()

	dv, _, err := reader.ReadDocumentVersion(
		t.Context(), versionKey(docUUID, version), nil)
	test.Mustf(t, err, "read version %d", version)

	return dv
}

// insertHybridKey stores a hybrid signing key the way the archiver does.
func insertHybridKey(
	t *testing.T, db *pgxpool.Pool, kid string, notBefore time.Time,
) {
	t.Helper()

	spec, err := sigchain.GenerateHybridKeySpec(kid)
	test.Mustf(t, err, "generate hybrid key")

	key := repo.SigningKey{
		Spec:      spec,
		IssuedAt:  time.Now(),
		NotBefore: notBefore,
		NotAfter:  notBefore.Add(180 * 24 * time.Hour),
	}

	data, err := json.Marshal(&key)
	test.Mustf(t, err, "marshal hybrid key")

	err = postgres.New(db).InsertSigningKey(t.Context(),
		postgres.InsertSigningKeyParams{
			Kid:  kid,
			Spec: data,
		})
	test.Mustf(t, err, "insert hybrid key")
}

// TestArchiveHybridFromStart runs a new repository with the setting on: the
// first signing key is a hybrid key, and everything in the archive has a
// hybrid signature, the schema generations included.
func TestArchiveHybridFromStart(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	t.Parallel()

	logger := slog.New(test.NewLogHandler(t, slog.LevelError))

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunArchiver:             true,
		RunEventlogBuilder:      true,
		HybridArchiveSignatures: true,
	})

	client := tc.DocumentsClient(t,
		itest.StandardClaims(t, "doc_read doc_write"))

	ctx := t.Context()

	const (
		docUUID = "e3b7a3de-5a0f-4d0c-8a3f-6d2f5b9f7c41"
		docURI  = "article://test/hybrid-from-start"
	)

	_, err := client.Update(ctx, &repository.UpdateRequest{
		Uuid:     docUUID,
		Document: baseDocument(docUUID, docURI),
	})
	test.Mustf(t, err, "create article")

	served, keys := servedSigningKeys(t, tc)
	test.Equalf(t, 1, len(served), "one signing key")
	test.Equalf(t, true, strings.Contains(served["1"], `"kty":"AKP"`),
		"the first key is a hybrid key when the setting is on")

	firstKey := keys.GetKeyByID("1")
	test.NotNilf(t, firstKey, "look up the first key")

	if time.Until(firstKey.NotBefore) > 0 {
		t.Fatal("the first key of a repository must be usable at once")
	}

	reader := repo.NewArchiveReader(repo.ArchiveReaderOptions{
		S3:          tc.Env.S3,
		Bucket:      tc.Env.Bucket,
		SigningKeys: keys,
	})

	noParent := ""

	eventually(t, "the archived version", func() error {
		_, _, err := reader.ReadDocumentVersion(
			ctx, versionKey(docUUID, 1), &noParent)

		return err
	})

	// The generation archiver polls every ten seconds, so give it time.
	var generation repo.ArchivedGeneration

	deadline := time.Now().Add(30 * time.Second)

	for {
		data, _, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket,
			"generations/1/generation.json")
		if err == nil {
			test.Mustf(t, json.Unmarshal(data, &generation),
				"unmarshal generation")

			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for the archived generation: %v", err)
		}

		time.Sleep(200 * time.Millisecond)
	}

	if len(generation.Schemas) == 0 {
		t.Fatal("expected the generation to have schemas")
	}

	// The generation names the signatures of its schemas by ref.
	for _, schema := range generation.Schemas {
		key := fmt.Sprintf("generations/1/schemas/%s@%s.json",
			schema.Name, schema.Version)

		_, meta, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket, key)
		test.Mustf(t, err, "read schema %s", key)
		test.Equalf(t, meta[repo.MetaSignature], schema.Signature,
			"the generation names schema %s by the ref of its signature",
			schema.Name)
		test.Equalf(t, 4, len(strings.Split(schema.Signature, ".")),
			"a hybrid ref has four segments")
	}

	// Wait for the archivers to have recorded what they have written, so
	// that nothing is being written while we look.
	eventually(t, "the archivers to settle", func() error {
		q := postgres.New(tc.DB)

		events, err := q.GetEventlogArchiver(ctx, 1)
		if err != nil {
			return fmt.Errorf("get eventlog archiver position: %w", err)
		}

		generations, err := q.GetSchemaGenerationArchiver(ctx)
		if err != nil {
			return fmt.Errorf("get generation archiver position: %w", err)
		}

		if events.Position < 1 || generations.Position < 1 {
			return errors.New("not archived yet")
		}

		return nil
	})

	// Every object in the archive is signed, and verifies. The public
	// keys are the one thing that isn't signed.
	var objects, sidecars int

	for _, key := range listObjectKeys(t, tc.Env.S3, tc.Env.Bucket, "") {
		if repo.IsSignatureSidecar(key) {
			sidecars++

			continue
		}

		if strings.HasPrefix(key, "signing-keys/") {
			continue
		}

		data, meta, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket, key)
		test.Mustf(t, err, "read %s", key)

		sidecarKey, err := repo.SignatureSidecarKey(key, meta[repo.MetaSignature])
		test.Mustf(t, err, "the metadata of %s must hold a hybrid ref", key)

		sidecar, _, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket, sidecarKey)
		test.Mustf(t, err, "read the sidecar of %s", key)

		sig, err := sigchain.Parse(string(sidecar))
		test.Mustf(t, err, "parse the signature of %s", key)

		test.Equalf(t, meta[repo.MetaSignature], sig.Ref(), "ref of %s", key)
		test.Mustf(t, sig.Verify(firstKey.Spec), "verify %s", key)
		test.Mustf(t, sig.CheckContent(data), "check content of %s", key)

		objects++
	}

	if objects < 3 {
		t.Fatalf("expected more than %d signed objects in the archive", objects)
	}

	test.Equalf(t, objects, sidecars, "one sidecar per signed object")
}

// failPuts makes an S3 client that refuses to put objects whose key the
// function matches.
func failPuts(client *s3.Client, match func(key string) bool) *s3.Client {
	opts := client.Options()

	return s3.New(opts, func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Initialize.Add(middleware.InitializeMiddlewareFunc(
				"FailPuts",
				func(
					ctx context.Context, in middleware.InitializeInput,
					next middleware.InitializeHandler,
				) (middleware.InitializeOutput, middleware.Metadata, error) {
					put, ok := in.Parameters.(*s3.PutObjectInput)
					if ok && match(aws.ToString(put.Key)) {
						return middleware.InitializeOutput{},
							middleware.Metadata{},
							errors.New("put refused by the test")
					}

					return next.HandleInitialize(ctx, in)
				}), middleware.Before)
		})
	})
}

// TestArchiveObjectNeverUnsigned holds the invariant that storeArchiveObject
// doesn't write an object it cannot sign: not without a key that is valid at
// the archived time of the object, and, for a hybrid signature, not without
// its sidecar.
func TestArchiveObjectNeverUnsigned(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	t.Parallel()

	logger := slog.New(test.NewLogHandler(t, slog.LevelError))

	tc := testingAPIServer(t, logger, testingServerOptions{})

	ctx := t.Context()

	newArchiver := func(client *s3.Client) *repo.Archiver {
		t.Helper()

		opts := tc.archiverOptions
		opts.S3 = client
		opts.HybridSignatures = true
		opts.MetricsRegisterer = prometheus.NewRegistry()

		archiver, err := repo.NewArchiver(opts)
		test.Mustf(t, err, "create archiver")

		// The first key of a repository is usable at once.
		test.Mustf(t, archiver.EnsureSigningKeys(ctx), "ensure signing keys")

		return archiver
	}

	object := func(archived time.Time) *repo.ArchivedDocumentVersion {
		return &repo.ArchivedDocumentVersion{
			URI:      "article://test/invariant",
			Version:  1,
			Archived: archived,
		}
	}

	keysUnder := func(prefix string) []string {
		t.Helper()

		return listObjectKeys(t, tc.Env.S3, tc.Env.Bucket, prefix)
	}

	t.Run("Stored", func(t *testing.T) {
		archiver := newArchiver(tc.Env.S3)

		ref, err := archiver.StoreArchiveObject(
			ctx, "invariant/ok.json", object(time.Now()))
		test.Mustf(t, err, "store object")

		parsed := storedSignature(t, tc, "invariant/ok.json", ref.Signature)
		test.Equalf(t, true, parsed.IsHybrid(), "a hybrid signature")
		test.Equalf(t, parsed.Ref(), ref.Ref, "returned ref")

		// Removing the object takes the sidecar with it.
		ref.Remove(ctx)

		test.Equalf(t, 0, len(keysUnder("invariant/ok.json")),
			"nothing must be left after a remove")
	})

	t.Run("NoSidecarNoObject", func(t *testing.T) {
		archiver := newArchiver(failPuts(tc.Env.S3, repo.IsSignatureSidecar))

		_, err := archiver.StoreArchiveObject(
			ctx, "invariant/no-sidecar.json", object(time.Now()))
		test.MustNotf(t, err, "store object when the sidecar cannot be written")

		test.Equalf(t, 0, len(keysUnder("invariant/no-sidecar.json")),
			"the object must not be written without its sidecar")
	})

	t.Run("NoObjectNoSidecar", func(t *testing.T) {
		archiver := newArchiver(failPuts(tc.Env.S3, func(key string) bool {
			return !repo.IsSignatureSidecar(key)
		}))

		_, err := archiver.StoreArchiveObject(
			ctx, "invariant/no-object.json", object(time.Now()))
		test.MustNotf(t, err, "store object when the object cannot be written")

		test.Equalf(t, 0, len(keysUnder("invariant/no-object.json")),
			"the sidecar of an object that wasn't written must be removed")
	})

	t.Run("NoKeyNoObject", func(t *testing.T) {
		archiver := newArchiver(tc.Env.S3)

		for name, archived := range map[string]time.Time{
			"before": time.Now().Add(-24 * time.Hour),
			"after":  time.Now().Add(181 * 24 * time.Hour),
		} {
			key := "invariant/no-key-" + name + ".json"

			_, err := archiver.StoreArchiveObject(ctx, key, object(archived))
			test.MustNotf(t, err,
				"store an object archived %s the validity of the key", name)

			test.Equalf(t, 0, len(keysUnder(key)),
				"nothing must be written without a valid key")
		}
	})
}

// TestArchiveHybridRestoreFailsOnTamperedSidecar checks that a restore, which
// is the one place the service itself depends on the archive, refuses a
// document whose hybrid signature has been taken away.
func TestArchiveHybridRestoreFailsOnTamperedSidecar(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	t.Parallel()

	// The restore is retried and fails every time, which is logged.
	logger := slog.New(test.NewLogHandler(t, slog.LevelError+1))

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunEventlogBuilder: true,
	})

	client := tc.DocumentsClient(t,
		itest.StandardClaims(t,
			"doc_read doc_write doc_delete doc_restore"))

	ctx := t.Context()

	const (
		docUUID = "9f0f1f6e-1d4b-4a59-8f0e-2a1f6f3c9d51"
		docURI  = "article://test/tampered-restore"
	)

	stop := tc.StartArchiver(t, true)

	_, err := client.Update(ctx, &repository.UpdateRequest{
		Uuid:     docUUID,
		Document: baseDocument(docUUID, docURI),
	})
	test.Mustf(t, err, "create article")

	_, err = client.Delete(ctx, &repository.DeleteDocumentRequest{
		Uuid: docUUID,
	})
	test.Mustf(t, err, "delete article")

	record := waitForDeleteRecord(ctx, t, client, docUUID,
		func(rec *repository.DeleteRecord) bool {
			return rec.Finalised != ""
		})

	// Stop the archiver so that the restore isn't attempted until the
	// archive has been tampered with.
	stop()

	deletedPrefix := fmt.Sprintf("deleted/%s/%019d/", docUUID, record.Id)

	var removed int

	for _, key := range listObjectKeys(t, tc.Env.S3, tc.Env.Bucket,
		deletedPrefix+"versions/") {
		if !repo.IsSignatureSidecar(key) {
			continue
		}

		_, err := tc.Env.S3.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: aws.String(tc.Env.Bucket),
			Key:    aws.String(key),
		})
		test.Mustf(t, err, "remove sidecar")

		removed++
	}

	test.Equalf(t, 1, removed, "the sidecar of the one version")

	_, err = client.Restore(ctx, &repository.RestoreRequest{
		Uuid:           docUUID,
		DeleteRecordId: record.Id,
	})
	test.Mustf(t, err, "request restore")

	// Run the restore the way the archiver's poll loop does. It has to
	// fail on the version that has lost its signature.
	opts := tc.archiverOptions
	opts.HybridSignatures = true
	opts.MetricsRegisterer = prometheus.NewRegistry()

	archiver, err := repo.NewArchiver(opts)
	test.Mustf(t, err, "create archiver")
	test.Mustf(t, archiver.EnsureSigningKeys(ctx), "ensure signing keys")

	_, err = archiver.ProcessRestores(ctx)
	test.MustNotf(t, err, "restore a document that has lost a signature")

	if !strings.Contains(err.Error(), "get signature sidecar from S3") {
		t.Fatalf("expected the restore to fail on the sidecar, got: %v", err)
	}

	// Nothing was restored.
	_, err = client.Get(ctx, &repository.GetDocumentRequest{Uuid: docUUID})
	if !elephantrpc.IsCode(err, connect.CodeNotFound) &&
		!elephantrpc.IsCode(err, connect.CodeFailedPrecondition) {
		t.Fatalf("the document must not have been restored, got: %v", err)
	}
}
