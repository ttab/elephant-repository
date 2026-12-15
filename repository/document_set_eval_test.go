package repository_test

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/ttab/elephant-api/newsdoc"
	"github.com/ttab/elephant-api/repository"
	itest "github.com/ttab/elephant-repository/internal/test"
	elephantrpc "github.com/ttab/elephantine/rpc"
	"github.com/ttab/elephantine/test"
	"google.golang.org/protobuf/proto"
)

const (
	setUnit      = "unit://test/set-readers"
	setOtherUnit = "unit://test/set-others"

	setDocA = "60000000-0000-4000-8000-000000000001"
	setDocB = "60000000-0000-4000-8000-000000000002"
	setDocC = "60000000-0000-4000-8000-000000000003"
)

// setDocument is an article with a newsvalue, which the label expression the
// set tests configure turns into the label "nv<value>".
func setDocument(id string, newsvalue string) *newsdoc.Document {
	doc := baseDocument(id, "article://test/sets/"+id)

	doc.Meta[0].Value = newsvalue

	return doc
}

// setFixture starts a server where core/article is a bounded collection
// with newsvalue labels, and returns it with a client that can write
// documents and the client's subject.
func setFixture(
	t *testing.T, opts testingServerOptions,
) (TestContext, repository.Documents, string) {
	t.Helper()

	ctx := t.Context()
	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	opts.RunArchiver = true
	opts.RunEventlogBuilder = true

	tc := testingAPIServer(t, logger, opts)

	schemas := tc.SchemasClient(t, itest.StandardClaims(t, "schema_admin"))

	_, err := schemas.ConfigureType(ctx, &repository.ConfigureTypeRequest{
		Type: "core/article",
		Configuration: &repository.TypeConfiguration{
			BoundedCollection: true,
			LabelExpressions: []*repository.LabelExpression{{
				Expression: ".meta(type='core/newsvalue')@{value}",
				Template:   "nv{{.value.Value}}",
			}},
		},
	})
	test.Mustf(t, err, "configure core/article")

	// The configuration reaches the in-memory type configuration through
	// a notification.
	deadline := time.Now().Add(5 * time.Second)

	claims := itest.StandardClaims(t, "doc_read doc_write doc_delete")
	client := tc.DocumentsClient(t, claims)

	for {
		// GetMatching refuses the type until it's bounded.
		_, err := client.GetMatching(ctx, &repository.GetMatchingRequest{
			Type: "core/article",
		})
		if err == nil {
			break
		}

		if !elephantrpc.IsCode(err, connect.CodeInvalidArgument) ||
			time.Now().After(deadline) {
			t.Fatalf("wait for the type configuration: %v", err)
		}

		time.Sleep(10 * time.Millisecond)
	}

	return tc, client, claims.Subject
}

// setMembers follows a spec from after zero up to the eventlog head with
// EvaluateSets and returns the members it arrives at, as uuid to version.
func setMembers(
	t *testing.T, tc TestContext, client repository.Documents,
	spec *repository.DocumentSetSpec,
) map[string]int64 {
	t.Helper()

	ctx := t.Context()

	reader := tc.DocumentsClient(t, itest.StandardClaims(t, "eventlog_read"))

	head, err := reader.Eventlog(ctx, &repository.GetEventlogRequest{
		After: -1,
	})
	test.Mustf(t, err, "read the eventlog head")

	if len(head.Items) == 0 {
		t.Fatal("the eventlog is empty")
	}

	headID := head.Items[0].Id
	members := make(map[string]int64)
	after := int64(0)

	for after < headID {
		s := withAfter(spec, after)

		res, err := client.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
			Specs: []*repository.DocumentSetSpec{s},
		})
		test.Mustf(t, err, "evaluate the set after %d", after)

		if res.Specs[0].Error != nil {
			t.Fatalf("the spec failed: %s", res.Specs[0].Error.Message)
		}

		if res.Position <= after {
			t.Fatalf("no progress after %d", after)
		}

		for _, v := range res.Specs[0].Verdicts {
			if v.Match {
				members[v.Uuid] = v.Version
			} else {
				delete(members, v.Uuid)
			}
		}

		after = res.Position
	}

	return members
}

func withAfter(
	spec *repository.DocumentSetSpec, after int64,
) *repository.DocumentSetSpec {
	s, _ := proto.Clone(spec).(*repository.DocumentSetSpec)

	s.After = after

	return s
}

// listMembers lists what ListDocuments gives as a snapshot for the same set.
func listMembers(
	t *testing.T, client repository.Documents,
	principal string, status string, labels ...string,
) map[string]int64 {
	t.Helper()

	members := make(map[string]int64)

	var after string

	for {
		res, err := client.ListDocuments(t.Context(),
			&repository.ListDocumentsRequest{
				Selectors: []*repository.ListDocumentsSelector{{
					Type:   "core/article",
					Status: status,
					Labels: labels,
				}},
				Principal:      principal,
				RequireBounded: true,
				After:          after,
			})
		test.Mustf(t, err, "list the set")

		for _, item := range res.Items {
			members[item.Uuid] = item.Version
		}

		if res.Next == "" {
			return members
		}

		after = res.Next
	}
}

func waitForEvents(t *testing.T, tc TestContext) {
	t.Helper()

	// The eventlog builder writes events in the background, wait until
	// the latest write shows up in the eventlog.
	reader := tc.DocumentsClient(t, itest.StandardClaims(t, "eventlog_read"))
	deadline := time.Now().Add(10 * time.Second)

	var last int64

	for {
		res, err := reader.Eventlog(t.Context(),
			&repository.GetEventlogRequest{After: -1})
		test.Mustf(t, err, "read the eventlog head")

		if len(res.Items) > 0 && res.Items[0].Id == last {
			return
		}

		if len(res.Items) > 0 {
			last = res.Items[0].Id
		}

		if time.Now().After(deadline) {
			t.Fatal("the eventlog didn't settle in time")
		}

		time.Sleep(200 * time.Millisecond)
	}
}

func TestIntegrationEvaluateSets(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	ctx := t.Context()

	// A buffer of two events means that following from the start of the
	// eventlog has to go to the eventlog for all but the last events.
	tc, writer, subject := setFixture(t, testingServerOptions{
		DocumentStreamBuffer: 2,
	})

	readers := func() []*repository.ACLEntry {
		return []*repository.ACLEntry{
			{Uri: subject, Permissions: []string{"r", "w"}},
			{Uri: setUnit, Permissions: []string{"r"}},
		}
	}

	update := func(req *repository.UpdateRequest) {
		t.Helper()

		_, err := writer.Update(ctx, req)
		test.Mustf(t, err, "update %s", req.Uuid)
	}

	// A: published as nv3, then a draft that drops to nv4. Stays a member
	// of the usable nv3 set at v1, and leaves the current nv3 set.
	update(&repository.UpdateRequest{
		Uuid:     setDocA,
		Document: setDocument(setDocA, "3"),
		Acl:      readers(),
		Status:   []*repository.StatusUpdate{{Name: "usable"}},
	})
	update(&repository.UpdateRequest{
		Uuid:     setDocA,
		Document: setDocument(setDocA, "4"),
	})

	// B: nv3, created private and then shared with the unit.
	update(&repository.UpdateRequest{
		Uuid:     setDocB,
		Document: setDocument(setDocB, "3"),
	})
	update(&repository.UpdateRequest{
		Uuid: setDocB,
		Acl:  readers(),
	})

	// C: nv3 published at v1, v2 published, and then usable moved back
	// to v1. Then deleted, which takes it out of every set.
	update(&repository.UpdateRequest{
		Uuid:     setDocC,
		Document: setDocument(setDocC, "3"),
		Acl:      readers(),
		Status:   []*repository.StatusUpdate{{Name: "usable"}},
	})
	update(&repository.UpdateRequest{
		Uuid:     setDocC,
		Document: setDocument(setDocC, "3"),
		Status:   []*repository.StatusUpdate{{Name: "usable"}},
	})
	update(&repository.UpdateRequest{
		Uuid:   setDocC,
		Status: []*repository.StatusUpdate{{Name: "usable", Version: 1}},
	})

	waitForEvents(t, tc)

	member := tc.DocumentsClient(t,
		itest.StandardClaims(t, "docset_evaluate", setUnit))

	t.Run("CurrentWithLabels", func(t *testing.T) {
		got := setMembers(t, tc, member, &repository.DocumentSetSpec{
			Type:      "core/article",
			Labels:    []string{"nv3"},
			Principal: setUnit,
		})

		want := map[string]int64{setDocB: 1, setDocC: 2}

		test.EqualDiff(t, want, got, "members of the current nv3 set")
		test.EqualDiff(t, want,
			listMembers(t, member, setUnit, "", "nv3"),
			"the listing agrees")
	})

	t.Run("StatusWithLabels", func(t *testing.T) {
		got := setMembers(t, tc, member, &repository.DocumentSetSpec{
			Type:      "core/article",
			Status:    "usable",
			Labels:    []string{"nv3"},
			Principal: setUnit,
			Subset:    []string{".meta(type='core/newsvalue')@{value}"},
		})

		// A stays at v1 although its current version dropped the
		// label, and C's head was moved back to v1.
		want := map[string]int64{setDocA: 1, setDocC: 1}

		test.EqualDiff(t, want, got, "members of the usable nv3 set")
		test.EqualDiff(t, want,
			listMembers(t, member, setUnit, "usable", "nv3"),
			"the listing agrees")
	})

	t.Run("OtherPrincipal", func(t *testing.T) {
		got := setMembers(t, tc, member, &repository.DocumentSetSpec{
			Type:      "core/article",
			Principal: setUnit,
		})

		if len(got) != 3 {
			t.Fatalf("expected all three documents, got %v", got)
		}

		// A caller that is not in the unit is refused.
		other := tc.DocumentsClient(t,
			itest.StandardClaims(t, "docset_evaluate", setOtherUnit))

		_, err := other.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
			Specs: []*repository.DocumentSetSpec{{
				Type:      "core/article",
				Principal: setUnit,
			}},
		})
		test.MustNotf(t, err, "evaluate as another unit")

		if !elephantrpc.IsCode(err, connect.CodePermissionDenied) {
			t.Fatalf("expected permission_denied, got %v", err)
		}

		// One that can read everything may, and sees only what the
		// principal can read, not everything.
		readAll := tc.DocumentsClient(t,
			itest.StandardClaims(t, "docset_evaluate doc_admin"))

		got = setMembers(t, tc, readAll, &repository.DocumentSetSpec{
			Type:      "core/article",
			Principal: setOtherUnit,
		})

		test.EqualDiff(t, map[string]int64{}, got,
			"nothing is readable by the other unit")

		test.EqualDiff(t, map[string]int64{},
			listMembers(t, readAll, setOtherUnit, ""),
			"the listing as the other unit is empty for doc_admin too")
	})

	t.Run("RequireBounded", func(t *testing.T) {
		res, err := member.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
			Specs: []*repository.DocumentSetSpec{
				{
					Type:           "core/planning-item",
					Principal:      setUnit,
					RequireBounded: true,
				},
				{
					Type:           "core/article",
					Principal:      setUnit,
					RequireBounded: true,
				},
			},
		})
		test.Mustf(t, err, "evaluate with one unbounded type")

		if res.Specs[0].Error == nil ||
			res.Specs[0].Error.Code != "failed_precondition" {
			t.Fatalf("expected the unbounded spec to fail, got %v",
				res.Specs[0].Error)
		}

		if res.Specs[1].Error != nil {
			t.Fatalf("the bounded spec failed: %v", res.Specs[1].Error)
		}

		if len(res.Specs[1].Verdicts) == 0 {
			t.Fatal("expected verdicts for the bounded spec")
		}

		_, err = member.ListDocuments(ctx, &repository.ListDocumentsRequest{
			Selectors: []*repository.ListDocumentsSelector{{
				Type: "core/planning-item",
			}},
			Principal:      setUnit,
			RequireBounded: true,
		})
		test.MustNotf(t, err, "list an unbounded type")

		if !elephantrpc.IsCode(err, connect.CodeFailedPrecondition) {
			t.Fatalf("expected failed_precondition, got %v", err)
		}
	})

	t.Run("Scope", func(t *testing.T) {
		reader := tc.DocumentsClient(t,
			itest.StandardClaims(t, "doc_read", setUnit))

		_, err := reader.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
			Specs: []*repository.DocumentSetSpec{{
				Type:      "core/article",
				Principal: setUnit,
			}},
		})
		test.MustNotf(t, err, "evaluate without docset_evaluate")

		if !elephantrpc.IsCode(err, connect.CodePermissionDenied) {
			t.Fatalf("expected permission_denied, got %v", err)
		}

		_, err = reader.ListDocuments(ctx, &repository.ListDocumentsRequest{
			Selectors: []*repository.ListDocumentsSelector{{
				Type: "core/article",
			}},
			Principal: setUnit,
		})
		test.MustNotf(t, err, "list as a principal without docset_evaluate")

		if !elephantrpc.IsCode(err, connect.CodePermissionDenied) {
			t.Fatalf("expected permission_denied, got %v", err)
		}
	})

	t.Run("LabelsWithCheckpoint", func(t *testing.T) {
		_, err := member.ListDocuments(ctx, &repository.ListDocumentsRequest{
			Selectors: []*repository.ListDocumentsSelector{{
				Type:               "core/article",
				WorkflowCheckpoint: "usable",
				Labels:             []string{"nv3"},
			}},
			Principal: setUnit,
		})
		test.MustNotf(t, err, "combine labels and a checkpoint")

		if !elephantrpc.IsCode(err, connect.CodeInvalidArgument) {
			t.Fatalf("expected invalid_argument, got %v", err)
		}
	})

	t.Run("Delete", func(t *testing.T) {
		_, err := writer.Delete(ctx, &repository.DeleteDocumentRequest{
			Uuid: setDocC,
		})
		test.Mustf(t, err, "delete C")

		// The delete event is written when the archiver has finalised
		// the delete.
		deadline := time.Now().Add(10 * time.Second)

		for {
			got := setMembers(t, tc, member, &repository.DocumentSetSpec{
				Type:      "core/article",
				Principal: setUnit,
			})

			if _, ok := got[setDocC]; !ok {
				keys := slices.Sorted(maps.Keys(got))

				test.EqualDiff(t, []string{setDocA, setDocB}, keys,
					"the members after the delete")

				break
			}

			if time.Now().After(deadline) {
				t.Fatal("C was never removed from the set")
			}

			time.Sleep(200 * time.Millisecond)
		}
	})
}

// TestIntegrationEvaluateSetsWait checks that an EvaluateSets call at the head
// of the eventlog waits for the next event and is woken by it.
func TestIntegrationEvaluateSetsWait(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	ctx := t.Context()

	tc, writer, subject := setFixture(t, testingServerOptions{})

	_, err := writer.Update(ctx, &repository.UpdateRequest{
		Uuid:     setDocA,
		Document: setDocument(setDocA, "3"),
		Acl: []*repository.ACLEntry{
			{Uri: subject, Permissions: []string{"r", "w"}},
			{Uri: setUnit, Permissions: []string{"r"}},
		},
	})
	test.Mustf(t, err, "create A")

	waitForEvents(t, tc)

	member := tc.DocumentsClient(t,
		itest.StandardClaims(t, "docset_evaluate", setUnit))

	spec := &repository.DocumentSetSpec{
		Type:      "core/article",
		Principal: setUnit,
	}

	// Catch up to the head first.
	var after int64

	for {
		s := withAfter(spec, after)

		res, err := member.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
			Specs: []*repository.DocumentSetSpec{s},
		})
		test.Mustf(t, err, "catch up")

		if res.Position == after {
			break
		}

		after = res.Position
	}

	type result struct {
		res *repository.EvaluateSetsResponse
		err error
	}

	done := make(chan result, 1)

	go func() {
		s := withAfter(spec, after)

		res, err := member.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
			Specs:  []*repository.DocumentSetSpec{s},
			WaitMs: 20000,
		})

		done <- result{res: res, err: err}
	}()

	// Give the call time to start waiting.
	time.Sleep(200 * time.Millisecond)

	_, err = writer.Update(ctx, &repository.UpdateRequest{
		Uuid:     setDocA,
		Document: setDocument(setDocA, "4"),
	})
	test.Mustf(t, err, "update A")

	select {
	case r := <-done:
		test.Mustf(t, r.err, "wait for the update")

		verdicts := r.res.Specs[0].Verdicts

		if len(verdicts) != 1 || verdicts[0].Uuid != setDocA ||
			verdicts[0].Version != 2 {
			t.Fatalf("expected a verdict for A v2, got %v", verdicts)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the waiting call wasn't woken by the update")
	}

	// A caller ahead of the replica waits out its wait and gets its own
	// position back.
	s := withAfter(spec, after+1000)

	start := time.Now()

	res, err := member.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
		Specs:  []*repository.DocumentSetSpec{s},
		WaitMs: 300,
	})
	test.Mustf(t, err, "evaluate ahead of the replica")

	if time.Since(start) < 250*time.Millisecond {
		t.Fatal("the call ahead of the replica didn't wait")
	}

	if res.Position != s.After {
		t.Fatalf("expected position %d, got %d", s.After, res.Position)
	}
}

// TestIntegrationDocumentStreamRestoreBatch checks that the document stream
// moves past a batch that holds nothing but restore events, which it drops.
// It used to read such a batch again on every notification, so a restore of a
// document with more versions than the stream reads at a time stopped the
// stream for good.
func TestIntegrationDocumentStreamRestoreBatch(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	ctx := t.Context()

	tc, _, _ := setFixture(t, testingServerOptions{})

	claims := itest.StandardClaims(t,
		"doc_read doc_write doc_delete doc_restore eventlog_read")
	writer := tc.DocumentsClient(t, claims)

	acl := []*repository.ACLEntry{
		{Uri: claims.Subject, Permissions: []string{"r", "w"}},
		{Uri: setUnit, Permissions: []string{"r"}},
	}

	member := tc.DocumentsClient(t,
		itest.StandardClaims(t, "docset_evaluate", setUnit))

	spec := &repository.DocumentSetSpec{
		Type:      "core/article",
		Principal: setUnit,
	}

	// More versions than the stream reads in one batch, so that the
	// restore writes a whole batch of restore events.
	for i := range 60 {
		_, err := writer.Update(ctx, &repository.UpdateRequest{
			Uuid:     setDocA,
			Document: setDocument(setDocA, fmt.Sprint(i%5+1)),
			Acl:      acl,
		})
		test.Mustf(t, err, "write version %d", i+1)
	}

	waitForEvents(t, tc)

	// Catch up while the events are still in the buffer.
	var after int64

	for {
		res, err := member.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
			Specs: []*repository.DocumentSetSpec{withAfter(spec, after)},
		})
		test.Mustf(t, err, "catch up")

		if res.Position == after {
			break
		}

		after = res.Position
	}

	_, err := writer.Delete(ctx, &repository.DeleteDocumentRequest{
		Uuid: setDocA,
	})
	test.Mustf(t, err, "delete A")

	deletes, err := writer.ListDeleted(ctx, &repository.ListDeletedRequest{
		Uuid: setDocA,
	})
	test.Mustf(t, err, "list the deletes")

	deadline := time.Now().Add(10 * time.Second)

	for {
		_, err = writer.Restore(ctx, &repository.RestoreRequest{
			Uuid:           setDocA,
			DeleteRecordId: deletes.Deletes[0].Id,
			Acl:            acl,
		})
		if err == nil {
			break
		}

		// The delete hasn't been finalised yet.
		if !elephantrpc.IsCode(err, connect.CodeFailedPrecondition) ||
			time.Now().After(deadline) {
			t.Fatalf("restore A: %v", err)
		}

		time.Sleep(100 * time.Millisecond)
	}

	// The archiver restores the document in the background, wait until
	// the restore's events are in the eventlog.
	var finished bool

	for !finished {
		res, err := writer.Eventlog(ctx, &repository.GetEventlogRequest{
			After:     after,
			BatchSize: 500,
			WaitMs:    200,
		})
		test.Mustf(t, err, "read the eventlog")

		for _, evt := range res.Items {
			finished = finished || evt.Event == "restore_finished"
		}

		if time.Now().After(deadline) {
			t.Fatal("the restore didn't finish in time")
		}
	}

	_, err = writer.Update(ctx, &repository.UpdateRequest{
		Uuid:     setDocB,
		Document: setDocument(setDocB, "3"),
		Acl:      acl,
	})
	test.Mustf(t, err, "create B")

	// B is written after the restore has started, and has to come through
	// the stream after the restore's events.
	deadline = time.Now().Add(20 * time.Second)

	for {
		res, err := member.EvaluateSets(ctx, &repository.EvaluateSetsRequest{
			Specs:  []*repository.DocumentSetSpec{withAfter(spec, after)},
			WaitMs: 1000,
		})
		test.Mustf(t, err, "follow the stream")

		for _, v := range res.Specs[0].Verdicts {
			if v.Uuid == setDocB && v.Match {
				return
			}
		}

		after = res.Position

		if time.Now().After(deadline) {
			t.Fatalf("B never came through the stream, stuck at %d",
				after)
		}
	}
}
