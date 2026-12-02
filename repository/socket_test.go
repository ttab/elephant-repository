package repository_test

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	rpc_newsdoc "github.com/ttab/elephant-api/newsdoc"
	rpc "github.com/ttab/elephant-api/repository"
	"github.com/ttab/elephant-api/repositorysocket"
	itest "github.com/ttab/elephant-repository/internal/test"
	"github.com/ttab/elephant-repository/repository"
	"github.com/ttab/elephantine"
	"github.com/ttab/elephantine/test"
	"github.com/ttab/newsdoc"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestIntegrationSocket(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	ctx := t.Context()
	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	testdata := filepath.Join("..", "testdata")
	dataDir := filepath.Join(testdata, t.Name())
	docsDir := filepath.Join(dataDir, "documents")

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunArchiver:        true,
		RunEventlogBuilder: true,
		ConfigDirectory:    filepath.Join(dataDir, "config"),
	})

	client := tc.DocumentsClient(t,
		itest.StandardClaims(t, "doc_read doc_write doc_delete eventlog_read"))

	writeDoc(t, client, docsDir, "loss_plan", []*rpc.StatusUpdate{
		{Name: "usable"},
	})

	lossUUID := writeDoc(t, client, docsDir, "loss", []*rpc.StatusUpdate{
		{Name: "done"},
	})

	serverURL, err := url.Parse(tc.Server.URL)
	test.Mustf(t, err, "parse server URL")

	token, err := itest.AccessToken(tc.SigningKey,
		itest.StandardClaims(t, "doc_read"))
	test.Mustf(t, err, "create access token")

	t.Run("BadOrigin", func(t *testing.T) {
		tokenResp, err := client.GetSocketToken(ctx, &rpc.GetSocketTokenRequest{})
		test.Mustf(t, err, "get socket token")

		wsURL := serverURL.JoinPath("websocket", tokenResp.Token)
		wsURL.Scheme = "ws"

		header := http.Header{
			"Origin": []string{"https://example.com"},
		}

		_, resp, err := websocket.DefaultDialer.Dial(wsURL.String(), header)
		test.MustNotf(t, err, "dial websocket")

		_ = resp.Body.Close()
	})

	tokenResp, err := client.GetSocketToken(ctx, &rpc.GetSocketTokenRequest{})
	test.Mustf(t, err, "get socket token")

	wsURL := serverURL.JoinPath("websocket", tokenResp.Token)
	wsURL.Scheme = "ws"

	header := http.Header{
		"Origin": []string{"https://example.ecms.se"},
	}

	conn, wsResp, err := websocket.DefaultDialer.Dial(wsURL.String(), header)
	test.Mustf(t, err, "dial websocket")

	t.Cleanup(func() {
		err := wsResp.Body.Close()
		if err != nil && !errors.Is(err, os.ErrClosed) {
			t.Errorf("close websocket response body: %v", err)
		}
	})

	wsURL.Scheme = "http"

	// Immediately make a request with the same token to trigger rate limit.
	res, err := http.Get(wsURL.String())
	test.Mustf(t, err, "make throttling check request")

	_ = res.Body.Close()

	test.Equalf(t, http.StatusTooManyRequests, res.StatusCode,
		"get a too many requests response")

	callID := makeCall(t, conn, &repositorysocket.Call{
		Authenticate: &repositorysocket.Authenticate{
			Token: token,
		},
	})

	authResp, ok := readResponse(t, conn)
	if !ok {
		t.Fatal("socket was unexpectedly closed")
	}

	if authResp.CallId != callID {
		t.Fatal("authentication response call ID mismatch")
	}

	const (
		subCall   = "d063e44a-866c-47c5-9ba5-f10bffd753ed"
		unsubCall = "b8b959d0-69fa-4403-b691-813318478f60"
	)

	resp := newResponseCollection()

	go resp.ReadResponses(t, conn)

	makeCall(t, conn, &repositorysocket.Call{
		CallId: subCall,
		GetDocuments: &repositorysocket.GetDocuments{
			SetName: "planning",
			Type:    "core/planning-item",
			Timespan: &rpc.Timespan{
				From: "2025-11-14T00:00:00Z",
				To:   "2025-11-14T23:59:59Z",
			},
			Include: []string{
				".meta(type='core/assignment').links(rel='deliverable')@{uuid}",
			},
		},
	})

	var keyResp []*repositorysocket.Response

	batch, err := resp.AwaitDocumentBatch(subCall, 2*time.Second)
	test.Mustf(t, err, "get initial document batch")

	initInclBatch, err := resp.AwaitInclusionBatch(subCall, 2*time.Second)
	test.Mustf(t, err, "get initial inclusion batch")

	subSuccess, err := resp.AwaitResponse(subCall, nil, 2*time.Second)
	test.Mustf(t, err, "subscribe to document set")

	keyResp = append(keyResp, batch, initInclBatch, subSuccess)

	_, err = client.Update(ctx, &rpc.UpdateRequest{
		Uuid: lossUUID,
		Status: []*rpc.StatusUpdate{
			{Name: "usable", Version: 1},
		},
	})
	test.Mustf(t, err, "set usable status for loss article")

	status, err := resp.AwaitDocumentStatus(subCall, lossUUID, "usable", 1, 2*time.Second)
	test.Mustf(t, err, "get loss article status message")

	test.Equalf(t, "usable",
		status.DocumentUpdate.Event.WorkflowState,
		"workflow state is folded into the loss article status event")

	keyResp = append(keyResp, status)

	beachPlanUUID := writeDoc(t, client, docsDir, "beach_plan_v1", nil)

	beachPlanV1, err := resp.AwaitDocumentUpdate(
		subCall, beachPlanUUID, 1, 2*time.Second)
	test.Mustf(t, err, "get beach plan v1 document message")

	test.Equalf(t, 1, beachPlanV1.DocumentUpdate.Event.Version, "get v1 of beach plan")

	beachUUID := writeDoc(t, client, docsDir, "beach", nil)

	writeDoc(t, client, docsDir, "beach_plan_v2", nil)

	beachPlanV2, err := resp.AwaitDocumentUpdate(
		subCall, beachPlanUUID, 2, 2*time.Second)
	test.Mustf(t, err, "get beach plan v2 document message")

	test.Equalf(t, 2, beachPlanV2.DocumentUpdate.Event.Version, "get v2 of beach plan")

	beachInclusion, err := resp.AwaitInclusionBatch(subCall, 2*time.Second)
	test.Mustf(t, err, "get beach plan inclusion batch message")

	keyResp = append(keyResp, beachPlanV1, beachPlanV2, beachInclusion)

	_, err = client.Update(ctx, &rpc.UpdateRequest{
		Uuid: beachUUID,
		Status: []*rpc.StatusUpdate{
			{Name: "usable", Version: 1},
		},
	})
	test.Mustf(t, err, "set usable status for beach article")

	beachStatus, err := resp.AwaitDocumentStatus(subCall, beachUUID, "usable", 1, 2*time.Second)
	test.Mustf(t, err, "get beach article status message")

	test.Equalf(t, "usable",
		beachStatus.DocumentUpdate.Event.WorkflowState,
		"workflow state is folded into the beach article status event")

	keyResp = append(keyResp, beachStatus)

	// Move the beach planning out of time range
	writeDoc(t, client, docsDir, "beach_plan_v3", nil)

	var (
		planRem bool
		artRem  bool
	)

	// Wait for the beach plan and article to be removed.
	_, err = resp.AwaitResponse(subCall, func(resp *repositorysocket.Response) bool {
		if resp.Removed == nil {
			return false
		}

		switch resp.Removed.DocumentUuid {
		case beachPlanUUID:
			planRem = true
		case beachUUID:
			artRem = true
		default:
			return false
		}

		keyResp = append(keyResp, resp)

		return planRem && artRem
	}, 2*time.Second)
	test.Mustf(t, err, "get remove messages")

	_, err = client.Update(ctx, &rpc.UpdateRequest{
		Uuid: beachUUID,
		Status: []*rpc.StatusUpdate{
			{Name: "usable", Version: 1},
		},
	})
	test.Mustf(t, err, "republish beach article")

	// Waiting a bit here to make sure that we don't get more events.
	_, err = resp.AwaitDocumentStatus(subCall, beachUUID, "usable", 2, 2*time.Second)
	test.MustNotf(t, err, "get more events for beach article")

	makeCall(t, conn, &repositorysocket.Call{
		CallId: unsubCall,
		CloseDocumentSet: &repositorysocket.CloseDocumentSet{
			SetName: "planning",
		},
	})

	_, err = resp.AwaitResponse(unsubCall, nil, 2*time.Second)
	test.Mustf(t, err, "close document set")

	err = conn.WriteMessage(websocket.CloseMessage, nil)
	test.Mustf(t, err, "close socket gracefully")

	goldenOpts := []test.GoldenHelper{
		test.IgnoreTimestamps{},
		ignoreUUIDField("nonce"),
		ignoreUUIDField("document_nonce"),
	}

	test.MessagesAgainstGolden(t, regenerateTestFixtures(),
		keyResp, filepath.Join(dataDir, "messages.json"),
		goldenOpts...,
	)

	if os.Getenv("DUMP_MESSAGES") == "true" {
		// The messages are not completely stable, but they are useful for
		// reference when testing.
		err = elephantine.MarshalFile(
			filepath.Join(dataDir, "all_messages.json"),
			resp.Responses())
		test.Mustf(t, err, "write messages reference file")
	}
}

func TestIntegrationSocketPartial(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	ctx := t.Context()
	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	// Reuse the TestIntegrationSocket testdata for config and documents.
	testdata := filepath.Join("..", "testdata")
	socketDir := filepath.Join(testdata, "TestIntegrationSocket")
	docsDir := filepath.Join(socketDir, "documents")

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunArchiver:        true,
		RunEventlogBuilder: true,
		ConfigDirectory:    filepath.Join(socketDir, "config"),
	})

	client := tc.DocumentsClient(t,
		itest.StandardClaims(t, "doc_read doc_write doc_delete eventlog_read"))

	// Create beach_plan_v1 before subscribing so it appears in the
	// initial batch.
	beachPlanUUID := writeDoc(t, client, docsDir, "beach_plan_v1", nil)

	// Create the beach article so it can be included later when
	// beach_plan_v2 adds a deliverable link to it.
	beachUUID := writeDoc(t, client, docsDir, "beach", nil)

	serverURL, err := url.Parse(tc.Server.URL)
	test.Mustf(t, err, "parse server URL")

	token, err := itest.AccessToken(tc.SigningKey,
		itest.StandardClaims(t, "doc_read"))
	test.Mustf(t, err, "create access token")

	tokenResp, err := client.GetSocketToken(ctx, &rpc.GetSocketTokenRequest{})
	test.Mustf(t, err, "get socket token")

	wsURL := serverURL.JoinPath("websocket", tokenResp.Token)
	wsURL.Scheme = "ws"

	header := http.Header{
		"Origin": []string{"https://example.ecms.se"},
	}

	conn, wsResp, err := websocket.DefaultDialer.Dial(wsURL.String(), header)
	test.Mustf(t, err, "dial websocket")

	t.Cleanup(func() {
		err := wsResp.Body.Close()
		if err != nil && !errors.Is(err, os.ErrClosed) {
			t.Errorf("close websocket response body: %v", err)
		}
	})

	callID := makeCall(t, conn, &repositorysocket.Call{
		Authenticate: &repositorysocket.Authenticate{
			Token: token,
		},
	})

	authResp, ok := readResponse(t, conn)
	if !ok {
		t.Fatal("socket was unexpectedly closed")
	}

	if authResp.CallId != callID {
		t.Fatal("authentication response call ID mismatch")
	}

	// --- Verify that malformed subset expressions are rejected ---

	badSubsetCall := makeCall(t, conn, &repositorysocket.Call{
		GetDocuments: &repositorysocket.GetDocuments{
			SetName: "bad-subset",
			Type:    "core/planning-item",
			Subset:  []string{".meta(type='broken"},
		},
	})

	badSubsetResp, ok := readResponse(t, conn)
	if !ok {
		t.Fatal("socket was unexpectedly closed after malformed subset")
	}

	if badSubsetResp.CallId != badSubsetCall {
		t.Fatal("malformed subset response call ID mismatch")
	}

	if badSubsetResp.Error == nil {
		t.Fatal("expected error response for malformed subset expression")
	}

	test.Equalf(t, "invalid_argument", badSubsetResp.Error.ErrorCode,
		"malformed subset error code")

	if !strings.Contains(badSubsetResp.Error.ErrorMessage, "subset") {
		t.Fatalf("expected error message to mention subset, got: %s",
			badSubsetResp.Error.ErrorMessage)
	}

	const subCall = "a1b2c3d4-e5f6-7890-abcd-ef1234567890"

	resp := newResponseCollection()

	go resp.ReadResponses(t, conn)

	// Subscribe with subset for planning items and inclusion subset
	// for articles. Uses the doc annotation on the include expression
	// so that the full document is loaded for included articles.
	makeCall(t, conn, &repositorysocket.Call{
		CallId: subCall,
		GetDocuments: &repositorysocket.GetDocuments{
			SetName: "planning",
			Type:    "core/planning-item",
			Timespan: &rpc.Timespan{
				From: "2025-11-14T00:00:00Z",
				To:   "2025-11-14T23:59:59Z",
			},
			Include: []string{
				".meta(type='core/assignment').links(rel='deliverable')@{uuid:doc}",
			},
			Subset: []string{
				".meta(type='core/newsvalue')@{value}",
			},
			InclusionSubsets: map[string]*repositorysocket.Subsets{
				"core/article": {Expressions: []string{
					".content(type='core/text' role='heading-1').data{text}",
				}},
			},
		},
	})

	// --- Verify initial batch uses subset ---

	batch, err := resp.AwaitDocumentBatch(subCall, 2*time.Second)
	test.Mustf(t, err, "get initial document batch")

	db := batch.DocumentBatch

	// Find the beach plan document in the batch.
	var beachPlanState *repositorysocket.DocumentState

	for _, doc := range db.Documents {
		if doc.Meta != nil && doc.Meta.Type == "core/planning-item" {
			beachPlanState = doc

			break
		}
	}

	if beachPlanState == nil {
		t.Fatal("beach plan not found in initial batch")
	}

	if beachPlanState.Document != nil {
		t.Fatal("expected Document to be nil when subset is active")
	}

	if len(beachPlanState.Subset) != 1 {
		t.Fatalf("expected 1 subset entry in initial batch, got %d",
			len(beachPlanState.Subset))
	}

	ev, ok := beachPlanState.Subset[0].Values["value"]
	if !ok {
		t.Fatal("expected 'value' key in initial batch subset")
	}

	test.Equalf(t, "3", ev.Value, "extracted newsvalue from initial batch")

	_, err = resp.AwaitResponse(subCall, nil, 2*time.Second)
	test.Mustf(t, err, "subscribe to document set")

	// --- Write beach_plan_v2 to trigger update + inclusion ---

	// beach_plan_v2 adds a deliverable link to the beach article,
	// which triggers an inclusion change.
	writeDoc(t, client, docsDir, "beach_plan_v2", nil)

	// Verify DocumentUpdate has subset applied for the plan update.
	planUpdate, err := resp.AwaitDocumentUpdate(
		subCall, beachPlanUUID, 2, 2*time.Second)
	test.Mustf(t, err, "get beach plan v2 update")

	du := planUpdate.DocumentUpdate

	test.Equalf(t, int64(2), du.Event.Version, "beach plan v2 version")

	if du.Document != nil {
		t.Fatal("expected Document to be nil in update when subset is active")
	}

	if len(du.Subset) != 1 {
		t.Fatalf("expected 1 subset entry in update, got %d",
			len(du.Subset))
	}

	updateEV, ok := du.Subset[0].Values["value"]
	if !ok {
		t.Fatal("expected 'value' key in update subset")
	}

	test.Equalf(t, "3", updateEV.Value,
		"extracted newsvalue from update")

	// --- Verify inclusion batch uses inclusion subset ---

	inclResp, err := resp.AwaitInclusionBatch(subCall, 2*time.Second)
	test.Mustf(t, err, "get inclusion batch after plan v2")

	ib := inclResp.InclusionBatch
	if len(ib.Documents) == 0 {
		t.Fatal("expected at least one included document")
	}

	// Find the beach article in the inclusion batch.
	var beachIncl *repositorysocket.InclusionDocument

	for _, doc := range ib.Documents {
		if doc.Uuid == beachUUID {
			beachIncl = doc

			break
		}
	}

	if beachIncl == nil {
		t.Fatal("beach article not found in inclusion batch")
	}

	if beachIncl.State == nil {
		t.Fatal("expected state for included document")
	}

	if beachIncl.State.Document != nil {
		t.Fatal("expected Document to be nil for included doc with inclusion subset")
	}

	if len(beachIncl.State.Subset) != 1 {
		t.Fatalf("expected 1 subset entry for included doc, got %d",
			len(beachIncl.State.Subset))
	}

	textEV, ok := beachIncl.State.Subset[0].Values["text"]
	if !ok {
		t.Fatal("expected 'text' key in inclusion subset")
	}

	test.Equalf(t, "Svenska talangerna vann i VM-debuten",
		textEV.Value, "extracted heading from included article")

	err = conn.WriteMessage(websocket.CloseMessage, nil)
	test.Mustf(t, err, "close socket gracefully")
}

// TestIntegrationSocketIncludedAccess checks that a document set only sends
// updates for an included document to a subscriber who may read it, removes the
// document when the subscriber loses access, and includes it again when they
// regain it.
func TestIntegrationSocketIncludedAccess(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	ctx := t.Context()
	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	// Reuse the TestIntegrationSocket testdata for config and documents.
	testdata := filepath.Join("..", "testdata")
	socketDir := filepath.Join(testdata, "TestIntegrationSocket")
	docsDir := filepath.Join(socketDir, "documents")

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunArchiver:        true,
		RunEventlogBuilder: true,
		ConfigDirectory:    filepath.Join(socketDir, "config"),
	})

	writerClaims := itest.Claims(t, "writer", "doc_read doc_write")
	readerClaims := itest.Claims(t, "reader", "doc_read")

	writer := tc.DocumentsClient(t, writerClaims)
	reader := tc.DocumentsClient(t, readerClaims)

	// The article gets the default ACL, which only grants the writer
	// access.
	lossUUID := writeDoc(t, writer, docsDir, "loss", nil)

	// The planning that includes the article is shared with the reader.
	var plan newsdoc.Document

	err := elephantine.UnmarshalFile(
		filepath.Join(docsDir, "loss_plan.json"), &plan)
	test.Mustf(t, err, "unmarshal planning")

	_, err = writer.Update(ctx, &rpc.UpdateRequest{
		Uuid:     plan.UUID,
		Document: rpc_newsdoc.DocumentToRPC(plan),
		Acl: []*rpc.ACLEntry{
			{Uri: writerClaims.Subject, Permissions: []string{"r", "w"}},
			{Uri: readerClaims.Subject, Permissions: []string{"r"}},
		},
	})
	test.Mustf(t, err, "write planning")

	conn, resp := dialSocket(t, tc, reader, readerClaims)

	const subCall = "6f1f3f0e-8a52-4a43-9d6c-5d8f0b0d8d6e"

	makeCall(t, conn, &repositorysocket.Call{
		CallId: subCall,
		GetDocuments: &repositorysocket.GetDocuments{
			SetName: "planning",
			Type:    "core/planning-item",
			Timespan: &rpc.Timespan{
				From: "2025-11-14T00:00:00Z",
				To:   "2025-11-14T23:59:59Z",
			},
			Include: []string{
				".meta(type='core/assignment').links(rel='deliverable')@{uuid:doc}",
			},
		},
	})

	_, err = resp.AwaitResponse(subCall, nil, 2*time.Second)
	test.Mustf(t, err, "subscribe to document set")

	setReaderAccess := func(perms []string, what string) {
		t.Helper()

		_, err := writer.Update(ctx, &rpc.UpdateRequest{
			Uuid: lossUUID,
			Acl: []*rpc.ACLEntry{
				{Uri: readerClaims.Subject, Permissions: perms},
			},
		})
		test.Mustf(t, err, "%s", what)
	}

	awaitInclusion := func(version int64, what string) {
		t.Helper()

		_, err := resp.AwaitResponse(subCall, func(r *repositorysocket.Response) bool {
			if r.InclusionBatch == nil {
				return false
			}

			for _, d := range r.InclusionBatch.Documents {
				if d.Uuid != lossUUID {
					continue
				}

				return d.State.GetMeta().GetCurrentVersion() == version &&
					d.State.GetDocument() != nil
			}

			return false
		}, 2*time.Second)
		test.Mustf(t, err, "%s", what)
	}

	// Access is checked when an event is processed, not as of when it was
	// written. Events are processed in order, so a planning version the
	// reader has received means that everything before it has been
	// processed, and access can be changed without racing it.
	planVersion := int64(1)

	syncPlanning := func() {
		t.Helper()

		writeDoc(t, writer, docsDir, "loss_plan", nil)

		planVersion++

		_, err := resp.AwaitDocumentUpdate(
			subCall, plan.UUID, planVersion, 2*time.Second)
		test.Mustf(t, err, "get version %d of the planning", planVersion)
	}

	// Changes the reader may not see.
	writeDoc(t, writer, docsDir, "loss", []*rpc.StatusUpdate{
		{Name: "usable"},
	})

	syncPlanning()

	setReaderAccess([]string{"r"}, "grant the reader access to the article")
	awaitInclusion(2,
		"get the article as an inclusion once access was granted")

	writeDoc(t, writer, docsDir, "loss", nil)

	visible, err := resp.AwaitDocumentUpdate(subCall, lossUUID, 3, 2*time.Second)
	test.Mustf(t, err, "get the article update while the reader has access")

	test.Equalf(t, true, visible.DocumentUpdate.Included,
		"the article update is marked as included")
	test.Equalf(t, true, visible.DocumentUpdate.Document != nil,
		"the article update carries the document")

	setReaderAccess([]string{}, "revoke the reader's access to the article")

	_, err = resp.AwaitResponse(subCall, func(r *repositorysocket.Response) bool {
		return r.Removed != nil && r.Removed.DocumentUuid == lossUUID
	}, 2*time.Second)
	test.Mustf(t, err, "get a removal once access was revoked")

	// Another change the reader may not see.
	writeDoc(t, writer, docsDir, "loss", nil)

	syncPlanning()

	setReaderAccess([]string{"r"}, "grant the reader access again")
	awaitInclusion(4,
		"get the article as an inclusion once access was granted again")

	// The only article update the reader may have received is version 3,
	// everything else arrives as an inclusion or a removal.
	for _, r := range resp.Responses() {
		u := r.DocumentUpdate
		if u == nil || u.Event == nil || u.Event.Uuid != lossUUID {
			continue
		}

		if u.Event.Event != "document" || u.Event.Version != 3 {
			t.Errorf("got an unexpected %q event for version %d of the article",
				u.Event.Event, u.Event.Version)
		}
	}
}

func TestIntegrationSocketEventlog(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	ctx := t.Context()
	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	// Reuse the TestIntegrationSocket testdata for config and documents.
	testdata := filepath.Join("..", "testdata")
	dataDir := filepath.Join(testdata, t.Name())
	socketDir := filepath.Join(testdata, "TestIntegrationSocket")
	docsDir := filepath.Join(socketDir, "documents")

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunArchiver:        true,
		RunEventlogBuilder: true,
		ConfigDirectory:    filepath.Join(socketDir, "config"),
	})

	client := tc.DocumentsClient(t,
		itest.StandardClaims(t, "doc_read doc_write eventlog_read"))

	// Write beach_plan_v1 before subscribing so that we test
	// playback from the docstream buffer.
	beachPlanUUID := writeDoc(t, client, docsDir, "beach_plan_v1", nil)

	serverURL, err := url.Parse(tc.Server.URL)
	test.Mustf(t, err, "parse server URL")

	token, err := itest.AccessToken(tc.SigningKey,
		itest.StandardClaims(t, "eventlog_read doc_read"))
	test.Mustf(t, err, "create access token")

	tokenResp, err := client.GetSocketToken(ctx, &rpc.GetSocketTokenRequest{})
	test.Mustf(t, err, "get socket token")

	wsURL := serverURL.JoinPath("websocket", tokenResp.Token)
	wsURL.Scheme = "ws"

	header := http.Header{
		"Origin": []string{"https://example.ecms.se"},
	}

	conn, wsResp, err := websocket.DefaultDialer.Dial(wsURL.String(), header)
	test.Mustf(t, err, "dial websocket")

	t.Cleanup(func() {
		err := wsResp.Body.Close()
		if err != nil && !errors.Is(err, os.ErrClosed) {
			t.Errorf("close websocket response body: %v", err)
		}
	})

	callID := makeCall(t, conn, &repositorysocket.Call{
		Authenticate: &repositorysocket.Authenticate{
			Token: token,
		},
	})

	authResp, ok := readResponse(t, conn)
	if !ok {
		t.Fatal("socket was unexpectedly closed")
	}

	if authResp.CallId != callID {
		t.Fatal("authentication response call ID mismatch")
	}

	const (
		evtCall   = "e1e2e3e4-f5f6-7890-abcd-ef1234567890"
		closeCall = "c1c2c3c4-d5d6-7890-abcd-ef1234567890"
	)

	resp := newResponseCollection()

	go resp.ReadResponses(t, conn)

	// Subscribe to the eventlog with after=0 to get buffer playback
	// (beach_plan_v1 should be in the buffer). Use type subsets to
	// test partial document extraction.
	afterZero := int64(0)

	makeCall(t, conn, &repositorysocket.Call{
		CallId: evtCall,
		GetEventlog: &repositorysocket.GetEventlog{
			Name:  "test-eventlog",
			After: &afterZero,
			DocumentTypes: []string{
				"core/planning-item",
				"core/article",
			},
			TypeSubsets: map[string]*repositorysocket.Subsets{
				"core/planning-item": {Expressions: []string{
					".meta(type='core/newsvalue')@{value}",
				}},
				"core/article": {Expressions: []string{
					".content(type='core/text' role='heading-1').data{text}",
				}},
			},
		},
	})

	// Await the subscription confirmation.
	_, err = resp.AwaitResponse(evtCall, nil, 2*time.Second)
	test.Mustf(t, err, "subscribe to eventlog")

	// Write the remaining beach documents.
	writeDoc(t, client, docsDir, "beach", nil)
	writeDoc(t, client, docsDir, "beach_plan_v2", nil)
	writeDoc(t, client, docsDir, "beach_plan_v3", nil)

	// Wait for the beach_plan_v3 event (the last expected event).
	_, err = resp.AwaitResponse(evtCall, func(r *repositorysocket.Response) bool {
		if r.Events == nil {
			return false
		}

		for _, item := range r.Events.Items {
			if item.Event != nil &&
				item.Event.Uuid == beachPlanUUID &&
				item.Event.Version == 3 {
				return true
			}
		}

		return false
	}, 5*time.Second)
	test.Mustf(t, err, "get beach plan v3 event")

	// Close the eventlog subscription.
	makeCall(t, conn, &repositorysocket.Call{
		CallId: closeCall,
		CloseEventlog: &repositorysocket.CloseEventlog{
			Name: "test-eventlog",
		},
	})

	_, err = resp.AwaitResponse(closeCall, nil, 2*time.Second)
	test.Mustf(t, err, "close eventlog subscription")

	err = conn.WriteMessage(websocket.CloseMessage, nil)
	test.Mustf(t, err, "close socket gracefully")

	// Collect all eventlog items from all Events responses into a
	// single normalized response for stable golden comparison
	// regardless of event batching.
	var allItems []*repositorysocket.EventlogItem

	for _, r := range resp.Responses() {
		if r.CallId == evtCall && r.Events != nil {
			allItems = append(allItems, r.Events.Items...)
		}
	}

	keyResp := []*repositorysocket.Response{
		{
			CallId: evtCall,
			Events: &repositorysocket.EventlogResponse{
				Items: allItems,
			},
		},
	}

	goldenOpts := []test.GoldenHelper{
		test.IgnoreTimestamps{},
		ignoreUUIDField("nonce"),
		ignoreUUIDField("document_nonce"),
	}

	test.MessagesAgainstGolden(t, regenerateTestFixtures(),
		keyResp, filepath.Join(dataDir, "messages.json"),
		goldenOpts...,
	)
}

type respNotification struct {
	Index    int
	Response *repositorysocket.Response
}

type responseCollection struct {
	m         sync.Mutex
	responses []*repositorysocket.Response

	lastAwait int

	notifyResp chan respNotification
}

func newResponseCollection() *responseCollection {
	return &responseCollection{
		notifyResp: make(chan respNotification, 64),
	}
}

func (rc *responseCollection) ReadResponses(t *testing.T, conn *websocket.Conn) {
	t.Helper()

	for {
		resp, ok := readResponse(t, conn)
		if !ok {
			return
		}

		rc.m.Lock()
		idx := len(rc.responses)
		rc.responses = append(rc.responses, resp)
		rc.m.Unlock()

		select {
		case rc.notifyResp <- respNotification{
			Index:    idx,
			Response: resp,
		}:
		case <-t.Context().Done():
			return
		}
	}
}

func (rc *responseCollection) Responses() []*repositorysocket.Response {
	rc.m.Lock()
	res := slices.Clone(rc.responses)
	rc.m.Unlock()

	return res
}

func (rc *responseCollection) AwaitDocumentBatch(
	callID string,
	timeout time.Duration,
) (*repositorysocket.Response, error) {
	resp, err := rc.AwaitResponse(callID, func(resp *repositorysocket.Response) bool {
		return resp.DocumentBatch != nil
	}, timeout)
	if err != nil {
		return nil, err
	}

	return resp, nil
}

func (rc *responseCollection) AwaitInclusionBatch(
	callID string,
	timeout time.Duration,
) (*repositorysocket.Response, error) {
	resp, err := rc.AwaitResponse(callID, func(resp *repositorysocket.Response) bool {
		return resp.InclusionBatch != nil
	}, timeout)
	if err != nil {
		return nil, err
	}

	return resp, nil
}

func (rc *responseCollection) AwaitDocumentStatus(
	callID string,
	docUUID string, status string, id int64,
	timeout time.Duration,
) (*repositorysocket.Response, error) {
	resp, err := rc.AwaitResponse(callID, func(resp *repositorysocket.Response) bool {
		if resp.DocumentUpdate == nil || resp.DocumentUpdate.Event == nil {
			return false
		}

		evt := resp.DocumentUpdate.Event

		return evt.Event == "status" && evt.Uuid == docUUID &&
			evt.Status == status && evt.StatusId == id
	}, timeout)
	if err != nil {
		return nil, err
	}

	return resp, nil
}

// AwaitDocumentUpdate waits for a document event for docUUID at the given
// version. The version is part of the match because a document is re-emitted
// at its current version when something else changes what its set includes, so
// a wait that matched any version would take that re-emit and read the
// version before the one the test wrote.
func (rc *responseCollection) AwaitDocumentUpdate(
	callID string,
	docUUID string,
	version int64,
	timeout time.Duration,
) (*repositorysocket.Response, error) {
	resp, err := rc.AwaitResponse(callID, func(resp *repositorysocket.Response) bool {
		if resp.DocumentUpdate == nil || resp.DocumentUpdate.Event == nil {
			return false
		}

		evt := resp.DocumentUpdate.Event

		return evt.Event == "document" &&
			evt.Uuid == docUUID &&
			evt.Version == version
	}, timeout)
	if err != nil {
		return nil, err
	}

	return resp, nil
}

func (rc *responseCollection) AwaitResponse(
	callID string,
	check func(resp *repositorysocket.Response) bool,
	timeout time.Duration,
) (*repositorysocket.Response, error) {
	deadline := time.After(timeout)

	responses := rc.Responses()

	for _, resp := range responses[rc.lastAwait:] {
		if resp.CallId != callID {
			continue
		}

		if resp.Error != nil {
			return nil, fmt.Errorf("call failed: %s: %s",
				resp.Error.ErrorCode, resp.Error.ErrorMessage)
		}

		if (check == nil && resp.Handled) || (check != nil && check(resp)) {
			return resp, nil
		}
	}

	rc.lastAwait = len(responses)

	for {
		select {
		case <-deadline:
			return nil, errors.New("deadline exceeded")
		case n := <-rc.notifyResp:
			rc.lastAwait = n.Index + 1
			resp := n.Response

			if resp.CallId != callID {
				continue
			}

			if resp.Error != nil {
				return nil, fmt.Errorf("call failed: %s: %s",
					resp.Error.ErrorCode, resp.Error.ErrorMessage)
			}

			if (check == nil && resp.Handled) || (check != nil && check(resp)) {
				return resp, nil
			}
		}
	}
}

func makeCall(
	t *testing.T,
	conn *websocket.Conn,
	call *repositorysocket.Call,
) string {
	t.Helper()

	if call.CallId == "" {
		call.CallId = uuid.NewString()
	}

	data, err := proto.Marshal(call)
	test.Mustf(t, err, "marshal message")

	err = conn.WriteMessage(websocket.BinaryMessage, data)
	test.Mustf(t, err, "write message")

	return call.CallId
}

func readResponse(
	t *testing.T, conn *websocket.Conn,
) (*repositorysocket.Response, bool) {
	t.Helper()

	msgType, data, err := conn.ReadMessage()
	if websocket.IsCloseError(err, websocket.CloseNoStatusReceived) {
		return nil, false
	}

	test.Mustf(t, err, "read message from websocket")

	var resp repositorysocket.Response

	switch msgType {
	case websocket.TextMessage:
		err := protojson.Unmarshal(data, &resp)
		test.Mustf(t, err, "unmarshal json response")
	case websocket.BinaryMessage:
		err := proto.Unmarshal(data, &resp)
		test.Mustf(t, err, "unmarshal protobuf response")
	case websocket.CloseMessage:
		t.Fatal("socket was closed")
	default:
		t.Fatalf("unexpected message type %d", msgType)
	}

	return &resp, true
}

// dialEventlogSocket creates a documents client and an authenticated websocket
// session with the scopes needed to write documents and read the eventlog,
// returning a started response collection.
func dialEventlogSocket(
	t *testing.T, tc TestContext,
) (rpc.Documents, *websocket.Conn, *responseCollection) {
	t.Helper()

	claims := itest.StandardClaims(t, "doc_read doc_write eventlog_read")
	client := tc.DocumentsClient(t, claims)
	conn, rc := dialSocket(t, tc, client, claims)

	return client, conn, rc
}

// dialSocket opens a websocket session through a socket token from client and
// authenticates it with claims, returning a started response collection.
func dialSocket(
	t *testing.T, tc TestContext,
	client rpc.Documents, claims elephantine.JWTClaims,
) (*websocket.Conn, *responseCollection) {
	t.Helper()

	ctx := t.Context()

	serverURL, err := url.Parse(tc.Server.URL)
	test.Mustf(t, err, "parse server URL")

	token, err := itest.AccessToken(tc.SigningKey, claims)
	test.Mustf(t, err, "create access token")

	tokenResp, err := client.GetSocketToken(ctx, &rpc.GetSocketTokenRequest{})
	test.Mustf(t, err, "get socket token")

	wsURL := serverURL.JoinPath("websocket", tokenResp.Token)
	wsURL.Scheme = "ws"

	header := http.Header{
		"Origin": []string{"https://example.ecms.se"},
	}

	conn, wsResp, err := websocket.DefaultDialer.Dial(wsURL.String(), header)
	test.Mustf(t, err, "dial websocket")

	t.Cleanup(func() {
		err := wsResp.Body.Close()
		if err != nil && !errors.Is(err, os.ErrClosed) {
			t.Errorf("close websocket response body: %v", err)
		}
	})

	callID := makeCall(t, conn, &repositorysocket.Call{
		Authenticate: &repositorysocket.Authenticate{
			Token: token,
		},
	})

	authResp, ok := readResponse(t, conn)
	if !ok {
		t.Fatal("socket was unexpectedly closed")
	}

	if authResp.CallId != callID {
		t.Fatal("authentication response call ID mismatch")
	}

	rc := newResponseCollection()

	go rc.ReadResponses(t, conn)

	return conn, rc
}

// eventlogHasEvent reports whether resp carries an eventlog event for docUUID.
// When eventType is non-empty the event type must also match.
func eventlogHasEvent(
	resp *repositorysocket.Response, docUUID string, eventType string,
) bool {
	if resp.Events == nil {
		return false
	}

	for _, item := range resp.Events.Items {
		if item.Event == nil || item.Event.Uuid != docUUID {
			continue
		}

		if eventType == "" || item.Event.Event == eventType {
			return true
		}
	}

	return false
}

func TestIntegrationSocketEventlogEventTypeFilter(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	socketDir := filepath.Join("..", "testdata", "TestIntegrationSocket")
	docsDir := filepath.Join(socketDir, "documents")

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunEventlogBuilder: true,
		ConfigDirectory:    filepath.Join(socketDir, "config"),
	})

	client, conn, rc := dialEventlogSocket(t, tc)

	// Two subscriptions on the same socket with different event-type filters.
	makeCall(t, conn, &repositorysocket.Call{
		CallId: "want-document",
		GetEventlog: &repositorysocket.GetEventlog{
			Name:   "want-document",
			Events: []string{"document"},
		},
	})

	_, err := rc.AwaitResponse("want-document", nil, 2*time.Second)
	test.Mustf(t, err, "subscribe want-document")

	makeCall(t, conn, &repositorysocket.Call{
		CallId: "want-status",
		GetEventlog: &repositorysocket.GetEventlog{
			Name:   "want-status",
			Events: []string{"status"},
		},
	})

	_, err = rc.AwaitResponse("want-status", nil, 2*time.Second)
	test.Mustf(t, err, "subscribe want-status")

	// Writing a plain document produces a document event but no status event.
	docUUID := writeDoc(t, client, docsDir, "beach_plan_v1", nil)

	// want-document must receive the document event.
	_, err = rc.AwaitResponse("want-document",
		func(r *repositorysocket.Response) bool {
			return eventlogHasEvent(r, docUUID, "document")
		}, 5*time.Second)
	test.Mustf(t, err, "want-document receives the document event")

	// want-status must not receive anything for that document.
	_, err = rc.AwaitResponse("want-status",
		func(r *repositorysocket.Response) bool {
			return eventlogHasEvent(r, docUUID, "")
		}, time.Second)
	if err == nil {
		t.Fatal("want-status should not receive document events")
	}
}

func TestIntegrationSocketEventlogRateLimit(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	socketDir := filepath.Join("..", "testdata", "TestIntegrationSocket")
	docsDir := filepath.Join(socketDir, "documents")

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunEventlogBuilder: true,
		ConfigDirectory:    filepath.Join(socketDir, "config"),
		// Tiny bucket with effectively no refill so the live stream trips the
		// limiter after a couple of events.
		EventlogStream: repository.EventlogStreamConfig{
			Burst: 2,
			Rate:  rate.Limit(0.001),
		},
	})

	client, conn, rc := dialEventlogSocket(t, tc)

	makeCall(t, conn, &repositorysocket.Call{
		CallId:      "flood",
		GetEventlog: &repositorysocket.GetEventlog{Name: "flood"},
	})

	_, err := rc.AwaitResponse("flood", nil, 2*time.Second)
	test.Mustf(t, err, "subscribe flood")

	// Flood the live stream with more events than the burst allows.
	writeDoc(t, client, docsDir, "beach_plan_v1", nil)
	writeDoc(t, client, docsDir, "beach", nil)
	writeDoc(t, client, docsDir, "beach_plan_v2", nil)

	for range 4 {
		writeDoc(t, client, docsDir, "beach_plan_v3", nil)
	}

	// The subscription should be stopped with a rate_limited error. The check
	// never matches, so AwaitResponse surfaces the error response instead.
	_, err = rc.AwaitResponse("flood",
		func(_ *repositorysocket.Response) bool {
			return false
		}, 10*time.Second)
	if err == nil || !strings.Contains(err.Error(), "rate_limited") {
		t.Fatalf("expected rate_limited error, got: %v", err)
	}

	// The socket should still be open: a fresh subscription must succeed.
	makeCall(t, conn, &repositorysocket.Call{
		CallId:      "after-limit",
		GetEventlog: &repositorysocket.GetEventlog{Name: "after-limit"},
	})

	_, err = rc.AwaitResponse("after-limit", nil, 2*time.Second)
	test.Mustf(t, err, "subscribe after rate limit")
}

func TestIntegrationSocketEventlogResumeOOB(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	socketDir := filepath.Join("..", "testdata", "TestIntegrationSocket")
	docsDir := filepath.Join(socketDir, "documents")

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunEventlogBuilder: true,
		ConfigDirectory:    filepath.Join(socketDir, "config"),
		// Tiny buffer so a handful of writes rotate the resume position out
		// of range.
		EventlogStream: repository.EventlogStreamConfig{BufferSize: 2},
	})

	client, conn, rc := dialEventlogSocket(t, tc)

	// A live subscription lets us observe when the stream has buffered the
	// latest events, so the resume below is reliably out of range.
	makeCall(t, conn, &repositorysocket.Call{
		CallId:      "live",
		GetEventlog: &repositorysocket.GetEventlog{Name: "live"},
	})

	_, err := rc.AwaitResponse("live", nil, 2*time.Second)
	test.Mustf(t, err, "subscribe live")

	beachPlanUUID := writeDoc(t, client, docsDir, "beach_plan_v1", nil)

	writeDoc(t, client, docsDir, "beach", nil)
	writeDoc(t, client, docsDir, "beach_plan_v2", nil)
	writeDoc(t, client, docsDir, "beach_plan_v3", nil)

	// Wait until the latest event has been buffered (buffer size 2, so the
	// oldest buffered event is now well past event 1).
	_, err = rc.AwaitResponse("live",
		func(r *repositorysocket.Response) bool {
			if r.Events == nil {
				return false
			}

			for _, item := range r.Events.Items {
				if item.Event != nil &&
					item.Event.Uuid == beachPlanUUID &&
					item.Event.Version == 3 {
					return true
				}
			}

			return false
		}, 5*time.Second)
	test.Mustf(t, err, "observe beach plan v3 on the live subscription")

	// Resuming from event 0 is older than the buffer now holds, so it must
	// fail with eventlog_resume_oob rather than silently dropping events.
	afterZero := int64(0)

	makeCall(t, conn, &repositorysocket.Call{
		CallId: "resume-old",
		GetEventlog: &repositorysocket.GetEventlog{
			Name:  "resume-old",
			After: &afterZero,
		},
	})

	_, err = rc.AwaitResponse("resume-old", nil, 2*time.Second)
	if err == nil || !strings.Contains(err.Error(), "eventlog_resume_oob") {
		t.Fatalf("expected eventlog_resume_oob error, got: %v", err)
	}
}

func TestIntegrationSocketEventlogColdResume(t *testing.T) {
	if testing.Short() {
		t.SkipNow()
	}

	logger := slog.New(test.NewLogHandler(t, slog.LevelInfo))

	socketDir := filepath.Join("..", "testdata", "TestIntegrationSocket")
	docsDir := filepath.Join(socketDir, "documents")

	tc := testingAPIServer(t, logger, testingServerOptions{
		RunEventlogBuilder: true,
		ConfigDirectory:    filepath.Join(socketDir, "config"),
	})

	client, conn, rc := dialEventlogSocket(t, tc)

	// Subscribe with a resume position against a cold (empty) buffer, before
	// any documents are written. This is the documented post-restart case: the
	// resume does not error, it silently proceeds live.
	afterZero := int64(0)

	makeCall(t, conn, &repositorysocket.Call{
		CallId: "cold-resume",
		GetEventlog: &repositorysocket.GetEventlog{
			Name:  "cold-resume",
			After: &afterZero,
		},
	})

	_, err := rc.AwaitResponse("cold-resume", nil, 2*time.Second)
	test.Mustf(t, err, "cold resume subscribes without an out-of-bounds error")

	// Events written after subscribing are delivered live.
	docUUID := writeDoc(t, client, docsDir, "beach_plan_v1", nil)

	_, err = rc.AwaitResponse("cold-resume",
		func(r *repositorysocket.Response) bool {
			return eventlogHasEvent(r, docUUID, "document")
		}, 5*time.Second)
	test.Mustf(t, err, "cold resume receives live events")
}
