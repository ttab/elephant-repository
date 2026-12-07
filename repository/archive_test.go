package repository_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ttab/elephant-api/repository"
	itest "github.com/ttab/elephant-repository/internal/test"
	"github.com/ttab/elephant-repository/postgres"
	repo "github.com/ttab/elephant-repository/repository"
	"github.com/ttab/elephantine/test"
	"github.com/ttab/hybridsig/sigchain"
)

// eventually retries fn until it succeeds, and fails the test if it hasn't
// within ten seconds. The archiver works in the background, so its results
// have to be waited for.
func eventually(t *testing.T, what string, fn func() error) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)

	for {
		err := fn()
		if err == nil {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s: %v", what, err)
		}

		time.Sleep(50 * time.Millisecond)
	}
}

func versionKey(docUUID string, version int64) string {
	return fmt.Sprintf("documents/%s/versions/%019d.json", docUUID, version)
}

// servedSigningKeys fetches the public signing keys from the server and
// returns them by key ID, both as raw JSON and as a key set.
func servedSigningKeys(
	t *testing.T, tc TestContext,
) (map[string]string, *repo.SigningKeySet) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(),
		http.MethodGet, tc.Server.URL+"/signing-keys", nil)
	test.Mustf(t, err, "create signing keys request")

	res, err := tc.Server.Client().Do(req)
	test.Mustf(t, err, "get signing keys")

	defer func() {
		test.Mustf(t, res.Body.Close(), "close signing keys response")
	}()

	test.Equalf(t, http.StatusOK, res.StatusCode, "signing keys status")

	data, err := io.ReadAll(res.Body)
	test.Mustf(t, err, "read signing keys")

	var doc struct {
		Keys []json.RawMessage `json:"keys"`
	}

	test.Mustf(t, json.Unmarshal(data, &doc), "unmarshal signing keys")

	raw := make(map[string]string)

	var set repo.SigningKeySet

	for _, k := range doc.Keys {
		var (
			spec  sigchain.KeySpec
			times struct {
				IssuedAt  int64 `json:"iat"`
				NotBefore int64 `json:"nbf"`
				Expires   int64 `json:"exp"`
			}
		)

		test.Mustf(t, json.Unmarshal(k, &spec), "unmarshal served key")
		test.Mustf(t, json.Unmarshal(k, &times), "unmarshal served key times")

		raw[spec.KeyID] = string(compactJSON(t, k))

		set.Keys = append(set.Keys, repo.SigningKey{
			Spec:      &spec,
			IssuedAt:  time.Unix(times.IssuedAt, 0),
			NotBefore: time.Unix(times.NotBefore, 0),
			NotAfter:  time.Unix(times.Expires, 0),
		})
	}

	return raw, &set
}

func compactJSON(t *testing.T, data json.RawMessage) json.RawMessage {
	t.Helper()

	var v map[string]json.RawMessage

	test.Mustf(t, json.Unmarshal(data, &v), "unmarshal JSON object")

	out, err := json.Marshal(v)
	test.Mustf(t, err, "marshal JSON object")

	return out
}

// TestArchiveLegacyKeys starts the archiver against a database whose signing
// keys were written by the implementation before hybridsig, and checks that
// it carries on with them: the keys are loaded, served and archived as they
// were, new objects are signed with the current one of them, and no new key
// is generated.
func TestArchiveLegacyKeys(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	t.Parallel()

	legacy, _ := loadLegacyArchive(t)

	logger := slog.New(test.NewLogHandler(t, slog.LevelError))

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunArchiver:        true,
		RunEventlogBuilder: true,
		BeforeArchiver: func(t *testing.T, db *pgxpool.Pool) {
			t.Helper()

			q := postgres.New(db)

			for _, k := range legacy.Keys {
				err := q.InsertSigningKey(t.Context(),
					postgres.InsertSigningKeyParams{
						Kid:  k.Kid,
						Spec: []byte(k.Spec),
					})
				test.Mustf(t, err, "insert legacy signing key %q", k.Kid)
			}
		},
	})

	client := tc.DocumentsClient(t,
		itest.StandardClaims(t, "doc_read doc_write"))

	ctx := t.Context()

	const (
		docUUID = "0d2f2cbb-9d0a-4b53-8ad6-6a1d1f6f5a11"
		docURI  = "article://test/legacy-keys"
	)

	doc := baseDocument(docUUID, docURI)

	for range 2 {
		_, err := client.Update(ctx, &repository.UpdateRequest{
			Uuid:     docUUID,
			Document: doc,
		})
		test.Mustf(t, err, "write article")
	}

	served, keys := servedSigningKeys(t, tc)

	test.Equalf(t, len(legacy.Keys), len(served),
		"no signing key must have been generated")

	for _, k := range legacy.Keys {
		test.Equalf(t, k.PublicJWK, served[k.Kid], "served key %q", k.Kid)

		// The archiver publishes the keys to the bucket as well.
		eventually(t, "archived signing key", func() error {
			data, _, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket,
				"signing-keys/"+k.Kid+".json")
			if err != nil {
				return err
			}

			if string(data) != k.PublicJWK {
				t.Fatalf("archived signing key %q: got %s, want %s",
					k.Kid, data, k.PublicJWK)
			}

			return nil
		})
	}

	reader := repo.NewArchiveReader(repo.ArchiveReaderOptions{
		S3:          tc.Env.S3,
		Bucket:      tc.Env.Bucket,
		SigningKeys: keys,
	})

	parent := ""

	for version := int64(1); version <= 2; version++ {
		var (
			dv  *repo.ArchivedDocumentVersion
			sig string
		)

		eventually(t, "archived version", func() error {
			v, s, err := reader.ReadDocumentVersion(
				ctx, versionKey(docUUID, version), &parent)

			dv, sig = v, s

			return err
		})

		parsed, err := sigchain.Parse(sig)
		test.Mustf(t, err, "parse signature of version %d", version)

		// Key 3 is the only legacy key that is valid today.
		test.Equalf(t, "3", parsed.KeyID, "signing key of version %d", version)
		test.Equalf(t, false, parsed.IsHybrid(),
			"an EC key gives a classical signature")

		_, meta, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket,
			versionKey(docUUID, version))
		test.Mustf(t, err, "read version object")
		test.Equalf(t, sig, meta[repo.MetaSignature],
			"a classical signature is stored whole in the object metadata")

		eventually(t, "archived event", func() error {
			evt, _, err := reader.ReadEvent(ctx, dv.EventID, nil)
			if err != nil {
				return err
			}

			if evt.ObjectSignature != sig {
				t.Fatalf("the event must name the signature of the version")
			}

			return nil
		})

		parent = sig
	}

	test.Equalf(t, 0, countSidecars(t, tc, ""),
		"classical signatures have no sidecars")
}

func countSidecars(t *testing.T, tc TestContext, prefix string) int {
	t.Helper()

	var count int

	for _, key := range listObjectKeys(t, tc.Env.S3, tc.Env.Bucket, prefix) {
		if repo.IsSignatureSidecar(key) {
			count++
		}
	}

	return count
}

func waitForDeleteRecord(
	ctx context.Context, t *testing.T, client repository.Documents,
	docUUID string, done func(rec *repository.DeleteRecord) bool,
) *repository.DeleteRecord {
	t.Helper()

	var record *repository.DeleteRecord

	eventually(t, "delete record", func() error {
		deletes, err := client.ListDeleted(ctx,
			&repository.ListDeletedRequest{Uuid: docUUID})
		if err != nil {
			return err
		}

		if len(deletes.Deletes) != 1 {
			return fmt.Errorf("got %d delete records", len(deletes.Deletes))
		}

		if !done(deletes.Deletes[0]) {
			return fmt.Errorf("delete record is not in the wanted state")
		}

		record = deletes.Deletes[0]

		return nil
	})

	return record
}

// TestArchiveSidecarsFollowDocument checks that the signature sidecars of a
// document's archive objects go where the objects go: to the deleted prefix
// when the document is deleted, and away when the delete record is purged.
func TestArchiveSidecarsFollowDocument(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	t.Parallel()

	vec, _ := loadSignatureVectors(t)

	logger := slog.New(test.NewLogHandler(t, slog.LevelError))

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunArchiver:        true,
		RunEventlogBuilder: true,
	})

	client := tc.DocumentsClient(t,
		itest.StandardClaims(t,
			"doc_read doc_write doc_delete doc_restore doc_purge"))

	ctx := t.Context()

	const (
		docUUID = "5a1c7c1e-74f4-4c0f-a3a5-3f5f0f1f3a21"
		docURI  = "article://test/sidecars"
	)

	_, err := client.Update(ctx, &repository.UpdateRequest{
		Uuid:     docUUID,
		Document: baseDocument(docUUID, docURI),
	})
	test.Mustf(t, err, "create article")

	objectKey := versionKey(docUUID, 1)

	eventually(t, "archived version", func() error {
		_, _, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket, objectKey)

		return err
	})

	// The document is signed with an EC key and so has no sidecars. Put
	// one where a hybrid signature would have had it: what moves and
	// removes the objects must not care which kind of signature they have.
	sidecarKey, err := repo.SignatureSidecarKey(
		objectKey, vec.V1ChildOfClassical.Ref)
	test.Mustf(t, err, "get sidecar key")

	putSidecar(t, tc, sidecarKey, vec.V1ChildOfClassical.Signature)

	_, err = client.Delete(ctx, &repository.DeleteDocumentRequest{
		Uuid: docUUID,
	})
	test.Mustf(t, err, "delete article")

	record := waitForDeleteRecord(ctx, t, client, docUUID,
		func(rec *repository.DeleteRecord) bool {
			return rec.Finalised != ""
		})

	deletedPrefix := fmt.Sprintf("deleted/%s/%019d/", docUUID, record.Id)
	movedSidecarKey := deletedPrefix +
		strings.TrimPrefix(sidecarKey, "documents/"+docUUID+"/")

	test.Equalf(t, 0,
		len(listObjectKeys(t, tc.Env.S3, tc.Env.Bucket, "documents/"+docUUID+"/")),
		"nothing must be left under the document prefix")

	data, _, err := readObject(ctx, tc.Env.S3, tc.Env.Bucket, movedSidecarKey)
	test.Mustf(t, err, "read the moved sidecar")
	test.Equalf(t, vec.V1ChildOfClassical.Signature, string(data),
		"the sidecar must have been moved with its object")

	test.Equalf(t, true,
		objectExists(t, tc.Env.S3, tc.Env.Bucket,
			deletedPrefix+strings.TrimPrefix(objectKey, "documents/"+docUUID+"/")),
		"the object must have been moved")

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
		len(listObjectKeys(t, tc.Env.S3, tc.Env.Bucket, "deleted/"+docUUID+"/")),
		"a purge must remove the sidecars with the objects")
}
