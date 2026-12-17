package repository

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/ttab/elephant-api/repository"
	"github.com/ttab/elephantine"
	"github.com/ttab/elephantine/rpc"
	"github.com/ttab/newsdoc"
)

const (
	// EvaluateSetsMaxSpecs caps the number of specs in an EvaluateSets
	// request.
	EvaluateSetsMaxSpecs = 1000
	// EvaluateSetsBatchSize is the most events an EvaluateSets call
	// reads.
	EvaluateSetsBatchSize = 100
	// EvaluateSetsMaxWait caps how long an EvaluateSets call waits for
	// events.
	EvaluateSetsMaxWait = 30 * time.Second

	setsSourceBuffer   = "buffer"
	setsSourceEventlog = "eventlog"
	setsSourceNone     = "none"

	verdictMatch   = "match"
	verdictNoMatch = "no_match"
)

type setsMetrics struct {
	calls    *prometheus.CounterVec
	verdicts *prometheus.CounterVec
	refused  prometheus.Counter
}

func newSetsMetrics(reg prometheus.Registerer) (*setsMetrics, error) {
	var m setsMetrics

	prom := elephantine.NewMetricsHelper(reg)

	prom.CounterVec(&m.calls, prometheus.CounterOpts{
		Name: "repository_evaluate_sets_calls_total",
		Help: "EvaluateSets calls by where their events came from: " +
			"'buffer', 'eventlog' or 'none' when the wait ran out. " +
			"A steady share of 'eventlog' outside deploys means a " +
			"follower is falling behind or the document stream " +
			"buffer is too small.",
	}, []string{"source"})

	prom.CounterVec(&m.verdicts, prometheus.CounterOpts{
		Name: "repository_evaluate_sets_verdicts_total",
		Help: "Document set verdicts given by EvaluateSets, by " +
			"result; the volume is the evaluation work persistent " +
			"document sets put on the repository.",
	}, []string{"result"})

	prom.Counter(&m.refused, prometheus.CounterOpts{
		Name: "repository_evaluate_sets_refused_specs_total",
		Help: "EvaluateSets specs failed because their type is not a " +
			"bounded collection although the caller required one; " +
			"each means a persistent document set that stopped " +
			"following.",
	})

	err := prom.Err()
	if err != nil {
		return nil, fmt.Errorf("register document set metrics: %w", err)
	}

	return &m, nil
}

// WithDocumentStream gives the service the document stream that EvaluateSets
// reads events from. Without one EvaluateSets is unavailable.
func WithDocumentStream(stream *DocumentStream) DocumentsServiceOption {
	return func(svc *DocumentsService) {
		svc.stream = stream
	}
}

// evalSpec is a compiled DocumentSetSpec.
type evalSpec struct {
	after      int64
	docType    string
	labels     []string
	status     string
	timespan   *Timespan
	extractors []*newsdoc.ValueExtractor
	// subsetKey identifies the subset expressions, so that specs with the
	// same subset share its extraction.
	subsetKey string
	principal string
	failed    *repository.DocumentSetError
}

// EvaluateSets implements repository.Documents.
func (a *DocumentsService) EvaluateSets(
	ctx context.Context, req *repository.EvaluateSetsRequest,
) (*repository.EvaluateSetsResponse, error) {
	auth, err := RequireAnyScope(ctx, ScopeDocumentSetEvaluate)
	if err != nil {
		return nil, err
	}

	if a.stream == nil {
		return nil, rpc.Errorf(connect.CodeUnimplemented,
			"document set evaluation is not enabled")
	}

	if len(req.Specs) == 0 {
		return nil, rpc.RequiredArgument("specs")
	}

	if len(req.Specs) > EvaluateSetsMaxSpecs {
		return nil, rpc.InvalidArgumentf("specs",
			"cannot evaluate more than %d specs", EvaluateSetsMaxSpecs)
	}

	if req.WaitMs < 0 {
		return nil, rpc.InvalidArgument("wait_ms",
			"cannot be a negative number")
	}

	wait := min(time.Duration(req.WaitMs)*time.Millisecond,
		EvaluateSetsMaxWait)

	specs := make([]*evalSpec, len(req.Specs))

	for i, s := range req.Specs {
		spec, err := a.compileSetSpec(ctx, auth, i, s)
		if err != nil {
			return nil, err
		}

		specs[i] = spec
	}

	minAfter := specs[0].after

	for _, s := range specs[1:] {
		minAfter = min(minAfter, s.after)
	}

	items, position, source, err := a.readSetEvents(ctx, minAfter, wait)
	if err != nil {
		return nil, err
	}

	a.sets.calls.WithLabelValues(source).Inc()

	res, err := a.evaluateSets(ctx, specs, items)
	if err != nil {
		return nil, err
	}

	res.Position = max(position, minAfter)

	return res, nil
}

func (a *DocumentsService) compileSetSpec(
	ctx context.Context, auth *elephantine.AuthInfo,
	idx int, s *repository.DocumentSetSpec,
) (*evalSpec, error) {
	field := func(name string) string {
		return fmt.Sprintf("specs.%d.%s", idx, name)
	}

	if s == nil || s.Type == "" {
		return nil, rpc.RequiredArgument(field("type"))
	}

	if s.After < 0 {
		return nil, rpc.InvalidArgument(field("after"),
			"cannot be a negative number")
	}

	err := authorizePrincipal(auth, field("principal"), s.Principal)
	if err != nil {
		return nil, err
	}

	labels := slices.Clone(s.Labels)

	slices.Sort(labels)

	labels = slices.Compact(labels)

	spec := evalSpec{
		after:     s.After,
		docType:   s.Type,
		labels:    labels,
		status:    s.Status,
		principal: s.Principal,
	}

	if s.Timespan != nil {
		ts, err := TimespanFromRPC(s.Timespan)
		if err != nil {
			return nil, rpc.InvalidArgument(field("timespan"),
				err.Error())
		}

		spec.timespan = &ts
	}

	extractors, err := parseSubsetExpressions(s.Subset)
	if err != nil {
		return nil, rpc.WithMeta(err, "spec", fmt.Sprint(idx))
	}

	spec.extractors = extractors
	spec.subsetKey = strings.Join(s.Subset, "\x00")

	if s.RequireBounded {
		err := a.requireBounded(ctx, s.Type)

		switch {
		case rpc.IsCode(err, connect.CodeFailedPrecondition):
			a.sets.refused.Inc()

			spec.failed = &repository.DocumentSetError{
				Code: connect.CodeFailedPrecondition.String(),
				Message: fmt.Sprintf(
					"%q is not a bounded collection type",
					s.Type),
			}
		case err != nil:
			return nil, err
		}
	}

	return &spec, nil
}

// readSetEvents returns the events after the given event ID and the position
// they bring a reader to, waiting for events for at most wait. They come from
// the document stream's buffer, or from the eventlog when the buffer no longer
// holds them. Returns the source of the events for metrics.
func (a *DocumentsService) readSetEvents(
	ctx context.Context, after int64, wait time.Duration,
) ([]DocumentStreamItem, int64, string, error) {
	var timeout <-chan time.Time

	if wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()

		timeout = t.C
	}

	for {
		items, position, wake, ok := a.stream.ItemsAfter(
			after, EvaluateSetsBatchSize)
		if !ok {
			return a.readSetEventlog(ctx, after)
		}

		// The position can advance without items when only restore
		// events were read, which is still progress for the caller.
		if position > after {
			return items, position, setsSourceBuffer, nil
		}

		// A caller ahead of this replica waits for it to catch up just
		// as a caller at the head waits for new events.
		if timeout == nil {
			return nil, after, setsSourceNone, nil
		}

		select {
		case <-wake:
		case <-timeout:
			return nil, after, setsSourceNone, nil
		case <-ctx.Done():
			return nil, 0, "", waitEndedError(ctx)
		}
	}
}

// readSetEventlog reads the events after the given event ID from the eventlog,
// for a caller that the document stream's buffer can't serve: one that has
// fallen behind it, or any caller while the replica is newly started.
func (a *DocumentsService) readSetEventlog(
	ctx context.Context, after int64,
) ([]DocumentStreamItem, int64, string, error) {
	events, err := a.store.GetEventlog(ctx, after, EvaluateSetsBatchSize)
	if err != nil {
		return nil, 0, "", rpc.Internalf("read the eventlog: %w", err)
	}

	if len(events) == 0 {
		return nil, after, setsSourceEventlog, nil
	}

	items, err := loadDocumentStreamItems(ctx, a.store, events)
	if err != nil {
		return nil, 0, "", rpc.Internalf(
			"load documents for events: %w", err)
	}

	return items, events[len(events)-1].ID, setsSourceEventlog, nil
}

// setDocState is what a set spec is evaluated against for a document: the
// version that would be a member, and its labels, timespans and document.
type setDocState struct {
	version   int64
	labels    []string
	timespans []Timespan
	document  *newsdoc.Document
}

type versionKey struct {
	UUID    uuid.UUID
	Version int64
}

func (a *DocumentsService) evaluateSets(
	ctx context.Context, specs []*evalSpec, items []DocumentStreamItem,
) (*repository.EvaluateSetsResponse, error) {
	res := repository.EvaluateSetsResponse{
		Specs: make([]*repository.DocumentSetEvaluation, len(specs)),
	}

	types := make(map[string]bool)

	for i, s := range specs {
		res.Specs[i] = &repository.DocumentSetEvaluation{
			Error: s.failed,
		}

		if s.failed == nil {
			types[s.docType] = true
		}
	}

	var relevant []DocumentStreamItem

	for _, item := range items {
		if types[item.Event.Type] {
			relevant = append(relevant, item)
		}
	}

	if len(relevant) == 0 {
		return &res, nil
	}

	for _, item := range relevant {
		res.Events = append(res.Events, EventToRPC(item.Event))
	}

	access, err := a.setAccess(ctx, specs, relevant)
	if err != nil {
		return nil, err
	}

	versions, err := a.loadHeadVersions(ctx, specs, relevant)
	if err != nil {
		return nil, err
	}

	// Subsets are extracted once per document version and subset, however
	// many specs share them.
	subsets := make(map[string][]*repository.ExtractedValues)

	for i, s := range specs {
		if s.failed != nil {
			continue
		}

		eval := res.Specs[i]

		for _, item := range relevant {
			if item.Event.ID <= s.after || item.Event.Type != s.docType {
				continue
			}

			verdict := repository.DocumentSetVerdict{
				EventId: item.Event.ID,
				Uuid:    item.Event.UUID.String(),
			}

			state, ok := setState(s, item, versions)

			isMember := ok &&
				item.Event.Event != TypeDeleteDocument &&
				access[s.principal][item.Event.UUID] &&
				s.matches(state)

			if isMember {
				verdict.Match = true
				verdict.Version = state.version

				if len(s.extractors) > 0 && state.document != nil {
					key := fmt.Sprintf("%s:%d:%s",
						item.Event.UUID, state.version, s.subsetKey)

					sub, done := subsets[key]
					if !done {
						sub = collectSubset(
							*state.document, s.extractors)
						subsets[key] = sub
					}

					verdict.Subset = sub
				}

				a.sets.verdicts.WithLabelValues(verdictMatch).Inc()
			} else {
				a.sets.verdicts.WithLabelValues(verdictNoMatch).Inc()
			}

			eval.Verdicts = append(eval.Verdicts, &verdict)
		}
	}

	return &res, nil
}

// setState returns what the spec is evaluated against for the item, false if
// the document has no version that could be a member.
func setState(
	s *evalSpec, item DocumentStreamItem,
	versions map[versionKey]*setDocState,
) (*setDocState, bool) {
	data := item.Data
	if data == nil || data.DocumentVersion == 0 {
		return nil, false
	}

	if s.status == "" {
		return &setDocState{
			version:   data.DocumentVersion,
			labels:    item.Event.Labels,
			timespans: item.Timespans,
			document:  &data.Document,
		}, true
	}

	head, ok := data.Meta.Statuses[s.status]
	if !ok || head.Version <= 0 {
		return nil, false
	}

	state, ok := versions[versionKey{
		UUID:    item.Event.UUID,
		Version: head.Version,
	}]

	return state, ok
}

// matches checks the labels and timespans of the document state against the
// spec.
func (s *evalSpec) matches(state *setDocState) bool {
	for _, l := range s.labels {
		if !slices.Contains(state.labels, l) {
			return false
		}
	}

	if s.timespan == nil {
		return true
	}

	for _, ts := range state.timespans {
		if s.timespan.Overlaps(ts, 0) {
			return true
		}
	}

	return false
}

// setAccess checks read access to the documents of the items for every
// principal among the specs, with one query per principal for all the items.
func (a *DocumentsService) setAccess(
	ctx context.Context, specs []*evalSpec, items []DocumentStreamItem,
) (map[string]map[uuid.UUID]bool, error) {
	docs := make(map[string]map[uuid.UUID]bool)

	for _, s := range specs {
		if s.failed != nil {
			continue
		}

		ids, ok := docs[s.principal]
		if !ok {
			ids = make(map[uuid.UUID]bool)
			docs[s.principal] = ids
		}

		for _, item := range items {
			if item.Event.Type == s.docType &&
				item.Event.Event != TypeDeleteDocument {
				ids[item.Event.UUID] = true
			}
		}
	}

	access := make(map[string]map[uuid.UUID]bool, len(docs))

	for principal, ids := range docs {
		allowed := make(map[uuid.UUID]bool)
		access[principal] = allowed

		if len(ids) == 0 {
			continue
		}

		// Access is checked as the principal alone, never as the
		// caller, whose own scopes don't apply to a set.
		permitted, err := a.store.BulkCheckPermissions(ctx,
			BulkCheckPermissionRequest{
				UUIDs:       slices.Collect(maps.Keys(ids)),
				GranteeURIs: []string{principal},
				Permissions: []Permission{ReadPermission},
			})
		if err != nil {
			return nil, rpc.Internalf("check access: %w", err)
		}

		for _, id := range permitted {
			allowed[id] = true
		}
	}

	return access, nil
}

// loadHeadVersions loads the versions that the status heads of the items'
// documents point at, for the specs with a status. A status set matches on the
// labels and timespans of the version the head points at, and its subset comes
// from that version, while the stream items only carry the current version.
func (a *DocumentsService) loadHeadVersions(
	ctx context.Context, specs []*evalSpec, items []DocumentStreamItem,
) (map[versionKey]*setDocState, error) {
	refs := make(map[versionKey]bool)
	withDocument := make(map[versionKey]bool)

	for _, s := range specs {
		if s.failed != nil || s.status == "" {
			continue
		}

		for _, item := range items {
			if item.Event.Type != s.docType || item.Data == nil {
				continue
			}

			head, ok := item.Data.Meta.Statuses[s.status]
			if !ok || head.Version <= 0 {
				continue
			}

			key := versionKey{
				UUID:    item.Event.UUID,
				Version: head.Version,
			}

			refs[key] = true

			if len(s.extractors) > 0 {
				withDocument[key] = true
			}
		}
	}

	states := make(map[versionKey]*setDocState, len(refs))

	if len(refs) == 0 {
		return states, nil
	}

	infoRefs := make([]BulkGetReference, 0, len(refs))

	for key := range refs {
		infoRefs = append(infoRefs, BulkGetReference(key))
	}

	info, err := a.store.BulkGetVersionSearchInfo(ctx, infoRefs)
	if err != nil {
		return nil, rpc.Internalf("load status versions: %w", err)
	}

	for _, vi := range info {
		states[versionKey{UUID: vi.UUID, Version: vi.Version}] = &setDocState{
			version:   vi.Version,
			labels:    vi.Labels,
			timespans: vi.Timespans,
		}
	}

	if len(withDocument) == 0 {
		return states, nil
	}

	docRefs := make([]BulkGetReference, 0, len(withDocument))

	for key := range withDocument {
		docRefs = append(docRefs, BulkGetReference(key))
	}

	docs, err := a.store.BulkGetDocuments(ctx, docRefs)
	if err != nil {
		return nil, rpc.Internalf("load status versions: %w", err)
	}

	for _, d := range docs {
		state, ok := states[versionKey{UUID: d.UUID, Version: d.Version}]
		if !ok {
			continue
		}

		state.document = &d.Document
	}

	return states, nil
}
