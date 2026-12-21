package repository

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"iter"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	rpcdoc "github.com/ttab/elephant-api/newsdoc"
	"github.com/ttab/elephant-api/repository"
	"github.com/ttab/elephant-repository/internal"
	"github.com/ttab/elephantine"
	"github.com/ttab/elephantine/rpc"
	"github.com/ttab/langos"
	"github.com/ttab/newsdoc"
	"github.com/ttab/revisor"
	"golang.org/x/sync/errgroup"
)

type DocumentValidator interface {
	ValidateDocument(
		ctx context.Context, document *newsdoc.Document,
	) ([]revisor.ValidationResult, error)
	PruneDocument(
		ctx context.Context, document *newsdoc.Document,
	) ([]revisor.ValidationResult, error)
	ActiveGenerationID() int64
}

type WorkflowProvider interface {
	HasStatus(docType string, name string) bool
	EvaluateRules(input StatusRuleInput) []StatusRuleViolation
	GetDocumentWorkflow(docType string) (DocumentWorkflow, bool)
}

type UploadURLCreator interface {
	CreateUploadURL(ctx context.Context, id uuid.UUID) (string, error)
}

type BulkDocCache interface {
	GetDocuments(
		ctx context.Context,
		refs []BulkGetReference,
	) (iter.Seq[BulkGetItem], error)
}

func NewDocumentsService(
	store DocStore,
	sched ScheduleStore,
	validator DocumentValidator,
	workflows WorkflowProvider,
	assets UploadURLCreator,
	defaultLanguage string,
	docTypes *TypeConfigurations,
	docCache BulkDocCache,
	socketKey *ecdsa.PrivateKey,
	metricsRegisterer prometheus.Registerer,
	opts ...DocumentsServiceOption,
) (*DocumentsService, error) {
	listing, err := newListingMetrics(metricsRegisterer)
	if err != nil {
		return nil, err
	}

	sets, err := newSetsMetrics(metricsRegisterer)
	if err != nil {
		return nil, err
	}

	svc := DocumentsService{
		socketKey:       socketKey,
		store:           store,
		sched:           sched,
		validator:       validator,
		workflows:       workflows,
		assets:          assets,
		defaultLanguage: defaultLanguage,
		docTypes:        docTypes,
		docCache:        docCache,
		listing:         listing,
		sets:            sets,
		listMaxBytes:    DefaultListDocumentsMaxBytes,
	}

	for _, opt := range opts {
		opt(&svc)
	}

	return &svc, nil
}

// DocumentsServiceOption configures a DocumentsService.
type DocumentsServiceOption func(svc *DocumentsService)

// WithListDocumentsMaxBytes sets the cap on the size of the document data
// loaded for a ListDocuments page, which defaults to
// DefaultListDocumentsMaxBytes.
func WithListDocumentsMaxBytes(n int) DocumentsServiceOption {
	return func(svc *DocumentsService) {
		svc.listMaxBytes = n
	}
}

// Interface guard.
var _ repository.Documents = &DocumentsService{}

type DocumentsService struct {
	socketKey       *ecdsa.PrivateKey
	store           DocStore
	sched           ScheduleStore
	validator       DocumentValidator
	workflows       WorkflowProvider
	assets          UploadURLCreator
	defaultLanguage string
	docTypes        *TypeConfigurations
	docCache        BulkDocCache
	listing         *listingMetrics
	sets            *setsMetrics
	listMaxBytes    int
	stream          *DocumentStream
}

// GetSocketToken implements repository.Documents.
func (a *DocumentsService) GetSocketToken(
	ctx context.Context, _ *repository.GetSocketTokenRequest,
) (*repository.GetSocketTokenResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	token := NewSocketToken(auth.Claims.Subject,
		time.Now().Add(24*time.Hour))

	signedToken, err := token.Sign(a.socketKey)
	if err != nil {
		return nil, rpc.Internalf("failed to create token: %v", err)
	}

	return &repository.GetSocketTokenResponse{
		Token:   signedToken,
		Expires: token.Expires.Format(time.RFC3339),
	}, nil
}

type matchMethod int

const (
	matchByType matchMethod = iota
	matchByTimeRange
)

// GetMatching implements repository.Documents.
func (a *DocumentsService) GetMatching(
	ctx context.Context,
	req *repository.GetMatchingRequest,
) (*repository.GetMatchingResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if req.Type == "" {
		return nil, rpc.RequiredArgument("type")
	}

	if req.Filter != nil {
		return nil, rpc.InvalidArgument("filter", "not implemented yet")
	}

	typeConf, _, err := a.docTypes.GetConfiguration(ctx, req.Type)
	if err != nil {
		return nil, rpc.Internalf("get type configuration: %w", err)
	}

	method := matchByType

	if req.Timespan != nil {
		method = matchByTimeRange
	}

	if method == matchByType && !typeConf.BoundedCollection {
		return nil, rpc.InvalidArgument("type",
			"is not a bounded collection type")
	}

	var timespan *Timespan

	if req.Timespan != nil {
		ts, err := TimespanFromRPC(req.Timespan)
		if err != nil {
			return nil, rpc.InvalidArgument("timespan", err.Error())
		}

		timespan = &ts
	}

	var items []DocumentItem

	switch method {
	case matchByTimeRange:
		hits, err := a.store.ListDocumentsInTimeRange(
			ctx, req.Type, *timespan, req.Labels)
		if err != nil {
			return nil, rpc.Internalf(
				"get documents for time range: %v", err)
		}

		items = hits
	case matchByType:
		hits, err := a.store.ListDocumentsOfType(
			ctx, req.Type, nil, req.Labels)
		if err != nil {
			return nil, rpc.Internalf(
				"get documents by type range: %v", err)
		}

		items = hits
	default:
		panic(fmt.Sprintf("unexpected match method: %#v", method))
	}

	permReq := BulkCheckPermissionRequest{
		UUIDs: make([]uuid.UUID, len(items)),
		GranteeURIs: append([]string{
			auth.Claims.Subject,
		}, auth.Claims.Units...),
		Permissions: []Permission{ReadPermission},
	}

	versions := make(map[uuid.UUID]int64, len(items))

	for i := range items {
		versions[items[i].UUID] = items[i].CurrentVersion
		permReq.UUIDs[i] = items[i].UUID
	}

	allowedDocs, err := a.store.BulkCheckPermissions(ctx, permReq)
	if err != nil {
		return nil, rpc.Internalf("perform pernissions check: %w", err)
	}

	if len(allowedDocs) == 0 {
		return &repository.GetMatchingResponse{}, nil
	}

	getRefs := make([]BulkGetReference, len(allowedDocs))

	matches := make(map[uuid.UUID]*repository.DocumentMatch)

	for i := range allowedDocs {
		matches[allowedDocs[i]] = &repository.DocumentMatch{
			Uuid: allowedDocs[i].String(),
		}

		getRefs[i] = BulkGetReference{
			UUID:    allowedDocs[i],
			Version: versions[allowedDocs[i]],
		}
	}

	var meta map[uuid.UUID]*DocumentMeta

	// Ranging over a nil iterator panics, so documents starts out empty
	// and is only replaced when the documents were asked for.
	documents := iter.Seq[BulkGetItem](func(func(BulkGetItem) bool) {})

	grp, gCtx := errgroup.WithContext(ctx)

	if req.IncludeDocuments || req.Filter != nil {
		grp.Go(func() error {
			iter, err := a.docCache.GetDocuments(gCtx, getRefs)
			if err != nil {
				return fmt.Errorf("get documents: %w", err)
			}

			documents = iter

			return nil
		})
	}

	if req.IncludeMeta {
		grp.Go(func() error {
			m, err := a.store.BulkGetDocumentMeta(gCtx, allowedDocs)
			if err != nil {
				return fmt.Errorf("get document meta: %w", err)
			}

			meta = m

			return nil
		})
	}

	err = grp.Wait()
	if err != nil {
		return nil, rpc.Internalf("get match data: %v", err)
	}

	// TODO: This is probably where we would apply filters.

	for docID, m := range meta {
		match, ok := matches[docID]
		if !ok {
			continue
		}

		match.Meta = DocumentMetaToRPC(m)
	}

	for doc := range documents {
		docID, err := uuid.Parse(doc.Document.UUID)
		if err != nil {
			return nil, rpc.Internalf(
				"invalid document UUID: %w", err)
		}

		match, ok := matches[docID]
		if !ok {
			continue
		}

		match.Document = rpcdoc.DocumentToRPC(doc.Document)
		match.Version = doc.Version
	}

	res := repository.GetMatchingResponse{
		Matches: make([]*repository.DocumentMatch, 0, len(matches)),
	}

	for _, m := range matches {
		res.Matches = append(res.Matches, m)
	}

	return &res, nil
}

func DocumentMetaToRPC(meta *DocumentMeta) *repository.DocumentMeta {
	if meta == nil {
		return nil
	}

	resp := repository.DocumentMeta{
		Type:               meta.Type,
		Nonce:              meta.Nonce.String(),
		Created:            meta.Created.Format(time.RFC3339),
		CreatorUri:         meta.CreatorURI,
		Modified:           meta.Modified.Format(time.RFC3339),
		UpdaterUri:         meta.UpdaterURI,
		CurrentVersion:     meta.CurrentVersion,
		IsMetaDocument:     meta.MainDocument != "",
		MainDocument:       meta.MainDocument,
		WorkflowState:      meta.WorkflowState,
		WorkflowCheckpoint: meta.WorkflowCheckpoint,

		RestoredFromDeleteRecordId: meta.RestoredFromRecord,
	}

	if meta.RestoredFromNonce != nil {
		resp.RestoredFromNonce = meta.RestoredFromNonce.String()
	}

	for name, head := range meta.Statuses {
		if resp.Heads == nil {
			resp.Heads = make(map[string]*repository.Status)
		}

		resp.Heads[name] = StatusHeadToRPCStatus(head)
	}

	for _, a := range meta.Attachments {
		resp.Attachments = append(resp.Attachments,
			&repository.AttachmentRef{
				Name:    a.Name,
				Version: a.Version,
			})
	}

	for _, acl := range meta.ACL {
		resp.Acl = append(resp.Acl, &repository.ACLEntry{
			Uri:         acl.URI,
			Permissions: acl.Permissions,
		})
	}

	if meta.Lock.Expires != (time.Time{}) {
		resp.Lock = &repository.Lock{
			Uri:         meta.Lock.URI,
			Created:     meta.Lock.Created.Format(time.RFC3339),
			Expires:     meta.Lock.Expires.Format(time.RFC3339),
			App:         meta.Lock.App,
			Comment:     meta.Lock.Comment,
			Exclusivity: lockExclusivityToRPC(meta.Lock.Exclusivity),
		}
	}

	return &resp
}

// GetDeliverableInfo implements repository.Documents.
func (a *DocumentsService) GetDeliverableInfo(
	ctx context.Context, req *repository.GetDeliverableInfoRequest,
) (*repository.GetDeliverableInfoResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, ReadPermission)
	if err != nil {
		return nil, err
	}

	info, err := a.store.GetDeliverableInfo(ctx, docUUID)
	if err != nil {
		return nil, rpc.Internalf("load deliverable info: %v", err)
	}

	var res repository.GetDeliverableInfoResponse

	res.HasPlanningInfo = info.HasPlanningInfo

	if info.PlanningUUID != nil {
		res.PlanningUuid = info.PlanningUUID.String()
	}

	if info.AssignmentUUID != nil {
		res.AssignmentUuid = info.AssignmentUUID.String()
	}

	if info.EventUUID != nil {
		res.EventUuid = info.EventUUID.String()
	}

	return &res, nil
}

func (a *DocumentsService) BulkGetDeliverableInfo(
	ctx context.Context, req *repository.BulkGetDeliverableInfoRequest,
) (*repository.BulkGetDeliverableInfoResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if len(req.Uuids) == 0 {
		return nil, rpc.RequiredArgument("uuids")
	}

	if len(req.Uuids) > 200 {
		return nil, rpc.InvalidArgument("uuids",
			"limited to 200 documents")
	}

	uuids := make([]uuid.UUID, len(req.Uuids))

	for i, raw := range req.Uuids {
		id, err := uuid.Parse(raw)
		if err != nil {
			return nil, rpc.Errorf(connect.CodeInvalidArgument,
				"uuids: the %dnth UUID is invalid: %v", i, err)
		}

		uuids[i] = id
	}

	aclBypass := auth.Claims.HasAnyScope(
		ScopeDocumentReadAll, ScopeDocumentAdmin)

	if !aclBypass {
		ident := append([]string{auth.Claims.Subject}, auth.Claims.Units...)

		permitted, err := a.store.BulkCheckPermissions(ctx,
			BulkCheckPermissionRequest{
				UUIDs:       uuids,
				GranteeURIs: ident,
				Permissions: []Permission{ReadPermission},
			})
		if err != nil {
			return nil, rpc.Internalf("check ACL access: %v", err)
		}

		uuids = permitted
	}

	if len(uuids) == 0 {
		return &repository.BulkGetDeliverableInfoResponse{}, nil
	}

	infos, err := a.store.BulkGetDeliverableInfo(ctx, uuids)
	if err != nil {
		return nil, rpc.Internalf("load deliverable info: %v", err)
	}

	res := repository.BulkGetDeliverableInfoResponse{
		Items: make([]*repository.DeliverableInfo, 0, len(infos)),
	}

	for _, info := range infos {
		item := &repository.DeliverableInfo{
			Uuid: info.UUID.String(),
		}

		if info.PlanningUUID != nil {
			item.PlanningUuid = info.PlanningUUID.String()
		}

		if info.AssignmentUUID != nil {
			item.AssignmentUuid = info.AssignmentUUID.String()
		}

		if info.EventUUID != nil {
			item.EventUuid = info.EventUUID.String()
		}

		res.Items = append(res.Items, item)
	}

	return &res, nil
}

// BulkGetAssignmentInfo implements repository.Documents.
func (a *DocumentsService) BulkGetAssignmentInfo(
	ctx context.Context, req *repository.BulkGetAssignmentInfoRequest,
) (*repository.BulkGetAssignmentInfoResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if len(req.Uuids) == 0 {
		return nil, rpc.RequiredArgument("uuids")
	}

	if len(req.Uuids) > 200 {
		return nil, rpc.InvalidArgument("uuids",
			"limited to 200 assignments")
	}

	uuids := make([]uuid.UUID, len(req.Uuids))

	for i, raw := range req.Uuids {
		id, err := uuid.Parse(raw)
		if err != nil {
			return nil, rpc.Errorf(connect.CodeInvalidArgument,
				"uuids: the %dnth UUID is invalid: %v", i, err)
		}

		uuids[i] = id
	}

	infos, err := a.store.BulkGetAssignmentInfo(ctx, uuids)
	if err != nil {
		return nil, rpc.Internalf("load assignment info: %v", err)
	}

	// The caller doesn't name the planning items, so reading one is
	// checked after the lookup has found it. An assignment in a planning
	// item the caller may not read is left out like a missing one.
	aclBypass := auth.Claims.HasAnyScope(
		ScopeDocumentReadAll, ScopeDocumentAdmin)

	if !aclBypass && len(infos) > 0 {
		planning := make([]uuid.UUID, 0, len(infos))
		seen := make(map[uuid.UUID]bool, len(infos))

		for _, info := range infos {
			if seen[info.PlanningUUID] {
				continue
			}

			seen[info.PlanningUUID] = true

			planning = append(planning, info.PlanningUUID)
		}

		ident := append([]string{auth.Claims.Subject}, auth.Claims.Units...)

		permitted, err := a.store.BulkCheckPermissions(ctx,
			BulkCheckPermissionRequest{
				UUIDs:       planning,
				GranteeURIs: ident,
				Permissions: []Permission{ReadPermission},
			})
		if err != nil {
			return nil, rpc.Internalf("check ACL access: %v", err)
		}

		readable := make(map[uuid.UUID]bool, len(permitted))

		for _, id := range permitted {
			readable[id] = true
		}

		infos = slices.DeleteFunc(infos, func(info AssignmentInfo) bool {
			return !readable[info.PlanningUUID]
		})
	}

	res := repository.BulkGetAssignmentInfoResponse{
		Items: make([]*repository.AssignmentInfo, 0, len(infos)),
	}

	for _, info := range infos {
		item := &repository.AssignmentInfo{
			Uuid:         info.UUID.String(),
			PlanningUuid: info.PlanningUUID.String(),
		}

		for _, d := range info.Deliverables {
			item.DeliverableUuids = append(item.DeliverableUuids, d.String())
		}

		if info.EventUUID != nil {
			item.EventUuid = info.EventUUID.String()
		}

		res.Items = append(res.Items, item)
	}

	return &res, nil
}

// GetStatus implements repository.Documents.
func (a *DocumentsService) GetStatus(
	ctx context.Context, req *repository.GetStatusRequest,
) (*repository.GetStatusResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, ReadPermission)
	if err != nil {
		return nil, err
	}

	if req.Name == "" {
		return nil, rpc.RequiredArgument("name")
	}

	status, err := a.store.GetStatus(ctx, docUUID, req.Name, req.Id)
	if IsStoreErrorCode(err, ErrCodeNotFound) {
		return nil, rpc.NotFound(err.Error())
	} else if err != nil {
		return nil, rpc.Internalf("load status information: %v", err)
	}

	return &repository.GetStatusResponse{
		Status: StatusToRPC(status),
	}, nil
}

// GetStatusOverview implements repository.Documents.
func (a *DocumentsService) GetStatusOverview(
	ctx context.Context, req *repository.GetStatusOverviewRequest,
) (*repository.GetStatusOverviewResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if len(req.Uuids) == 0 {
		return nil, rpc.RequiredArgument("uuids")
	}

	if len(req.Uuids) > 200 {
		return nil, rpc.InvalidArgument("uuids",
			"limited to 200 documents")
	}

	uuids := make([]uuid.UUID, len(req.Uuids))

	for i := range req.Uuids {
		id, err := uuid.Parse(req.Uuids[i])
		if err != nil {
			return nil, rpc.Errorf(connect.CodeInvalidArgument,
				"uuids: the %dnth UUID is invalid: %v",
				i+i, err)
		}

		uuids[i] = id
	}

	aclBypass := auth.Claims.HasAnyScope(
		ScopeDocumentReadAll, ScopeDocumentAdmin)

	// If the caller doesn't have an ACL bypassing permission we filter down
	// the given UUIDs to the ones they have permission to.
	if !aclBypass {
		ident := append([]string{auth.Claims.Subject}, auth.Claims.Units...)

		permitted, err := a.store.BulkCheckPermissions(ctx,
			BulkCheckPermissionRequest{
				UUIDs:       uuids,
				GranteeURIs: ident,
				Permissions: []Permission{ReadPermission},
			})
		if err != nil {
			return nil, rpc.Internalf("check ACL access: %v", err)
		}

		uuids = permitted
	}

	data, err := a.store.GetStatusOverview(
		ctx, uuids, req.Statuses, req.GetMeta)
	if err != nil {
		return nil, rpc.Internalf(
			"get overview from database: %v", err)
	}

	var res repository.GetStatusOverviewResponse

	for _, di := range data {
		ri := repository.StatusOverviewItem{
			Uuid:               di.UUID.String(),
			CreatorUri:         di.CreatorURI,
			UpdaterUri:         di.UpdaterURI,
			Version:            di.CurrentVersion,
			Modified:           di.Updated.Format(time.RFC3339),
			Heads:              make(map[string]*repository.Status, len(di.Heads)),
			WorkflowState:      di.WorkflowStep,
			WorkflowCheckpoint: di.WorkflowCheckpoint,
		}

		for name, status := range di.Heads {
			ri.Heads[name] = StatusToRPC(status)
		}

		res.Items = append(res.Items, &ri)
	}

	return &res, nil
}

// GetStatusHistory returns the history of a status for a document.
func (a *DocumentsService) GetStatusHistory(
	ctx context.Context, req *repository.GetStatusHistoryRequest,
) (*repository.GetStatusHistoryReponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, ReadPermission)
	if err != nil {
		return nil, err
	}

	if req.Name == "" {
		return nil, rpc.RequiredArgument("name")
	}

	if req.Before != 0 && req.Before < 2 {
		return nil, rpc.InvalidArgument("before",
			"cannot be non-zero and less that 2")
	}

	history, err := a.store.GetStatusHistory(
		ctx, docUUID, req.Name, req.Before, 10,
	)
	if err != nil {
		return nil, rpc.Internalf(
			"failed to get history from store: %w", err)
	}

	res := repository.GetStatusHistoryReponse{
		Statuses: make([]*repository.Status, len(history)),
	}

	for i := range history {
		res.Statuses[i] = StatusToRPC(history[i])
	}

	return &res, nil
}

// GetNilStatuses implements repository.Documents.
func (a *DocumentsService) GetNilStatuses(
	ctx context.Context, req *repository.GetNilStatusesRequest,
) (*repository.GetNilStatusesResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentRead, ScopeDocumentReadAll, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, ReadPermission)
	if err != nil {
		return nil, err
	}

	stored, err := a.store.GetNilStatuses(ctx, docUUID, req.Names)
	if err != nil {
		return nil, rpc.Internalf("read status information: %v", err)
	}

	res := repository.GetNilStatusesResponse{
		Statuses: make(map[string]*repository.DocumentStatuses),
	}

	for name, statuses := range stored {
		var list repository.DocumentStatuses

		for i := range statuses {
			list.Items = append(list.Items, StatusToRPC(statuses[i]))
		}

		res.Statuses[name] = &list
	}

	return &res, nil
}

// GetPermissions returns the permissions you have for the document.
func (a *DocumentsService) GetPermissions(
	ctx context.Context, req *repository.GetPermissionsRequest,
) (*repository.GetPermissionsResponse, error) {
	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentRead, ScopeDocumentReadAll,
		ScopeDocumentWrite, ScopeDocumentDelete,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	resp := repository.GetPermissionsResponse{
		Permissions: make(map[string]string),
	}

	allSet := func(permissions ...Permission) bool {
		for _, p := range permissions {
			_, ok := resp.Permissions[string(p)]
			if !ok {
				return false
			}
		}

		return true
	}

	elevated := map[Permission][]string{
		ReadPermission:  {ScopeDocumentReadAll, ScopeDocumentAdmin},
		WritePermission: {ScopeDocumentAdmin},
	}

	for permission, scopes := range elevated {
		for _, s := range scopes {
			if !auth.Claims.HasScope(s) {
				continue
			}

			resp.Permissions[string(permission)] = "scope://" + s

			break
		}
	}

	// Return early if elevated privileges already granted us the needed
	// permissions.
	if allSet(ReadPermission, WritePermission) {
		return &resp, nil
	}

	acl, err := a.store.GetDocumentACL(ctx, docUUID)
	if err != nil {
		return nil, rpc.Internalf("failed to read document ACL: %w", err)
	}

	subs := []string{auth.Claims.Subject}
	subs = append(subs, auth.Claims.Units...)

	for _, sub := range subs {
		perms := aclPermissions(sub, acl)
		for _, perm := range perms {
			if allSet(perm) {
				continue
			}

			resp.Permissions[string(perm)] = sub
		}

		if allSet(ReadPermission, WritePermission) {
			break
		}
	}

	return &resp, nil
}

// bulkCheckPermissionsLimit is the most documents a BulkCheckPermissions
// request may name.
const bulkCheckPermissionsLimit = 200

// BulkCheckPermissions returns the requested documents that the caller holds a
// permission on.
func (a *DocumentsService) BulkCheckPermissions(
	ctx context.Context, req *repository.BulkCheckPermissionsRequest,
) (*repository.BulkCheckPermissionsResponse, error) {
	// The scopes GetPermissions takes, matched exactly: a scope restricted
	// to one document cannot cover a batch.
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRead, ScopeDocumentReadAll,
		ScopeDocumentWrite, ScopeDocumentDelete,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if req.Permission == "" {
		return nil, rpc.RequiredArgument("permission")
	}

	permission := Permission(req.Permission)
	if !IsValidPermission(permission) {
		return nil, rpc.InvalidArgument("permission",
			"must be one of \"r\", \"w\", \"m\" or \"s\"")
	}

	if len(req.Uuids) == 0 {
		return nil, rpc.RequiredArgument("uuids")
	}

	if len(req.Uuids) > bulkCheckPermissionsLimit {
		return nil, rpc.InvalidArgument("uuids", fmt.Sprintf(
			"limited to %d documents", bulkCheckPermissionsLimit))
	}

	uuids := make([]uuid.UUID, 0, len(req.Uuids))
	seen := make(map[uuid.UUID]bool, len(req.Uuids))

	for i, raw := range req.Uuids {
		id, err := uuid.Parse(raw)
		if err != nil {
			return nil, rpc.Errorf(connect.CodeInvalidArgument,
				"uuids: the UUID at index %d is invalid: %v", i, err)
		}

		if seen[id] {
			continue
		}

		seen[id] = true

		uuids = append(uuids, id)
	}

	// Elevated scopes grant the permission without a lookup, exactly as
	// in GetPermissions, so missing documents are included too.
	elevated := map[Permission][]string{
		ReadPermission:  {ScopeDocumentReadAll, ScopeDocumentAdmin},
		WritePermission: {ScopeDocumentAdmin},
	}

	if auth.Claims.HasAnyScope(elevated[permission]...) {
		return &repository.BulkCheckPermissionsResponse{
			Uuids: uuidStrings(uuids),
		}, nil
	}

	permitted, err := a.store.BulkCheckPermissions(ctx,
		BulkCheckPermissionRequest{
			UUIDs: uuids,
			GranteeURIs: append([]string{
				auth.Claims.Subject,
			}, auth.Claims.Units...),
			Permissions: []Permission{permission},
		})
	if err != nil {
		return nil, rpc.Internalf("check ACL access: %v", err)
	}

	// The store returns a row per matching ACL entry, in no particular
	// order, so filter the request instead to keep its order and drop
	// duplicates.
	allowed := make(map[uuid.UUID]bool, len(permitted))

	for _, id := range permitted {
		allowed[id] = true
	}

	result := make([]uuid.UUID, 0, len(allowed))

	for _, id := range uuids {
		if allowed[id] {
			result = append(result, id)
		}
	}

	return &repository.BulkCheckPermissionsResponse{
		Uuids: uuidStrings(result),
	}, nil
}

func uuidStrings(ids []uuid.UUID) []string {
	s := make([]string, len(ids))

	for i := range ids {
		s[i] = ids[i].String()
	}

	return s
}

func aclPermissions(sub string, acl []ACLEntry) []Permission {
	var perms []Permission

	for _, e := range acl {
		if e.URI != sub {
			continue
		}

		for _, p := range e.Permissions {
			perm := Permission(p)

			if slices.Contains(perms, perm) {
				continue
			}

			perms = append(perms, perm)
		}
	}

	return perms
}

// CompactedEventlog implements repository.Documents.
func (a *DocumentsService) CompactedEventlog(
	ctx context.Context,
	req *repository.GetCompactedEventlogRequest,
) (*repository.GetCompactedEventlogResponse, error) {
	_, err := RequireAnyScope(ctx, ScopeEventlogRead, ScopeDocumentAdmin)
	if err != nil {
		return nil, err
	}

	lastID, err := a.store.GetLastEventID(ctx)
	if IsStoreErrorCode(err, ErrCodeNotFound) {
		return &repository.GetCompactedEventlogResponse{}, nil
	} else if err != nil {
		return nil, rpc.Internalf(
			"failed to get the latest event ID: %w", err)
	}

	if req.After >= lastID {
		return &repository.GetCompactedEventlogResponse{}, nil
	}

	cr := GetCompactedEventlogRequest{
		After:  req.After,
		Until:  req.Until,
		Offset: req.Offset,
		Type:   req.Type,
	}

	if req.Limit != 0 {
		cr.Limit = &req.Limit
	}

	if cr.Until == 0 {
		increment := max(req.Limit, req.Limit*5, 500)
		cr.Until = min(cr.After+int64(increment), lastID)
	}

	switch {
	case cr.Until <= cr.After:
		return nil, rpc.InvalidArgument("until",
			"until must be greater than 'after'")
	case cr.Until > lastID:
		return nil, rpc.InvalidArgument("until",
			"cannot be greater than the latest event ID")
	case cr.Until-cr.After > 10000:
		return nil, rpc.InvalidArgument("until",
			"`until` cannot be greater than `after`+10000")
	}

	evts, err := a.store.GetCompactedEventlog(ctx, cr)
	if err != nil {
		return nil, rpc.Internalf(
			"failed to read eventlog from database: %w", err)
	}

	var res repository.GetCompactedEventlogResponse

	for i := range evts {
		res.Items = append(res.Items, EventToRPC(evts[i]))
	}

	return &res, nil
}

const (
	defaultEventlogBatchSize = 10
	maxEventlogBatchSize     = 500
)

// Eventlog returns document update events, optionally waiting for new events.
func (a *DocumentsService) Eventlog(
	ctx context.Context, req *repository.GetEventlogRequest,
) (*repository.GetEventlogResponse, error) {
	_, err := RequireAnyScope(ctx, ScopeEventlogRead, ScopeDocumentAdmin)
	if err != nil {
		return nil, err
	}

	var (
		wait      time.Duration
		waitBatch time.Duration
	)

	if req.WaitMs == 0 {
		wait = 2 * time.Second
	} else {
		wait = time.Duration(req.WaitMs) * time.Millisecond
	}

	if req.BatchWaitMs == 0 {
		waitBatch = 200 * time.Millisecond
	} else {
		waitBatch = time.Duration(req.BatchWaitMs) * time.Millisecond
	}

	after := req.After
	limit := min(req.BatchSize, maxEventlogBatchSize)

	if limit == 0 && after < 0 {
		// Default limit to abs(after) when after is negative. Don't
		// exceed the normal default though (so, no overflow gosec...)
		limit = internal.MustInt32(min(defaultEventlogBatchSize, -after))
	} else if limit == 0 {
		limit = defaultEventlogBatchSize
	}

	if after < 0 {
		evt, err := a.store.GetLastEvent(ctx)

		switch {
		case IsStoreErrorCode(err, ErrCodeNotFound):
			after = 0
		case err != nil:
			return nil, rpc.Internalf(
				"failed to get last event: %w", err)
		default:
			after = max(0, evt.ID+after)
		}
	}

	evts, err := a.store.GetEventlog(ctx, after, limit)
	if err != nil {
		return nil, rpc.Internalf(
			"failed to fetch events from store: %w", err)
	}

	var res repository.GetEventlogResponse

	maxID := req.After

	for i := range evts {
		if evts[i].ID > maxID {
			maxID = evts[i].ID
		}

		res.Items = append(res.Items, EventToRPC(evts[i]))
	}

	if wait < 0 || len(res.Items) == int(limit) {
		return &res, nil
	}

	return a.eventlogWaitLoop(ctx, maxID, limit, wait, waitBatch, &res)
}

func (a *DocumentsService) eventlogWaitLoop(
	ctx context.Context, after int64, limit int32,
	wait time.Duration, waitBatch time.Duration,
	res *repository.GetEventlogResponse,
) (*repository.GetEventlogResponse, error) {
	var batchTimeout <-chan time.Time

	timeout := time.After(wait)

	if len(res.Items) > 0 {
		batchTimeout = time.After(waitBatch)
	}

	newEvent := make(chan int64, 1)

	a.store.OnEventlog(ctx, newEvent)

	for {
		select {
		case <-batchTimeout:
			return res, nil
		case <-timeout:
			return res, nil
		case <-ctx.Done():
			return nil, waitEndedError(ctx)
		case <-newEvent:
		}

		evts, err := a.store.GetEventlog(
			ctx, after,
			// Limited in practice by maxEventlogBatchSize, so no
			// integer overflow.
			limit-internal.MustInt32(len(res.Items)),
		)
		if err != nil {
			return nil, rpc.Internalf(
				"failed to fetch events from store: %w", err)
		}

		for i := range evts {
			if evts[i].ID > after {
				after = evts[i].ID
			}

			res.Items = append(res.Items, EventToRPC(evts[i]))
		}

		if len(res.Items) == int(limit) {
			return res, nil
		}

		if batchTimeout == nil && len(res.Items) > 0 {
			batchTimeout = time.After(waitBatch)
		}
	}
}

// waitEndedError is the error a long poll that was ended by its context is
// answered with. A deadline and a cancellation are different things to a
// caller: a deadline is the wait the caller asked for running out, which is
// what Connect-Timeout-Ms turns into, and it is answered deadline_exceeded so
// that the caller can tell it from the client going away. Only an actual
// cancellation is canceled.
func waitEndedError(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return rpc.Errorf(connect.CodeDeadlineExceeded,
			"the deadline for the call was exceeded")
	}

	return rpc.Errorf(connect.CodeCanceled, "context cancelled")
}

func RPCToEvent(evt *repository.EventlogItem) (Event, error) {
	acl := make([]ACLEntry, len(evt.Acl))

	for i, a := range evt.Acl {
		if a == nil {
			continue
		}

		acl[i] = ACLEntry{
			URI:         a.Uri,
			Permissions: a.Permissions,
		}
	}

	docUUID, err := uuid.Parse(evt.Uuid)
	if err != nil {
		return Event{}, fmt.Errorf(
			"invalid document UUID for event: %w", err)
	}

	docNonce, err := uuid.Parse(evt.DocumentNonce)
	if err != nil {
		return Event{}, fmt.Errorf(
			"invalid document nonce for event: %w", err)
	}

	timestamp, err := time.Parse(time.RFC3339, evt.Timestamp)
	if err != nil {
		return Event{}, fmt.Errorf(
			"invalid timestamp for event: %w", err)
	}

	timespans, err := TimespanTuplesFromRPC(evt.Timespans)
	if err != nil {
		return Event{}, fmt.Errorf(
			"invalid timespans for event: %w", err)
	}

	var mainDoc *uuid.UUID

	if evt.MainDocument != "" {
		u, err := uuid.Parse(evt.MainDocument)
		if err != nil {
			return Event{}, fmt.Errorf(
				"invalid main document UUID: %w", err)
		}

		mainDoc = &u
	}

	return Event{
		ID:               evt.Id,
		Event:            EventType(evt.Event),
		UUID:             docUUID,
		Nonce:            docNonce,
		Type:             evt.Type,
		Timestamp:        timestamp,
		Updater:          evt.UpdaterUri,
		Version:          evt.Version,
		Status:           evt.Status,
		StatusID:         evt.StatusId,
		ACL:              acl,
		MainDocument:     mainDoc,
		MainDocumentType: evt.MainDocumentType,
		Language:         evt.Language,
		OldLanguage:      evt.OldLanguage,
		AttachedObjects:  evt.AttachedObjects,
		DetachedObjects:  evt.DetachedObjects,
		Timespans:        timespans,
	}, nil
}

func EventToRPC(evt Event) *repository.EventlogItem {
	acl := make([]*repository.ACLEntry, len(evt.ACL))

	for i, a := range evt.ACL {
		acl[i] = &repository.ACLEntry{
			Uri:         a.URI,
			Permissions: a.Permissions,
		}
	}

	var mainDoc string

	if evt.MainDocument != nil {
		mainDoc = evt.MainDocument.String()
	}

	var restoredFrom string

	if evt.RestoredFromNonce != nil {
		restoredFrom = evt.RestoredFromNonce.String()
	}

	return &repository.EventlogItem{
		Id:                 evt.ID,
		Event:              string(evt.Event),
		Uuid:               evt.UUID.String(),
		DocumentNonce:      evt.Nonce.String(),
		Type:               evt.Type,
		Timestamp:          evt.Timestamp.Format(time.RFC3339),
		UpdaterUri:         evt.Updater,
		Version:            evt.Version,
		Status:             evt.Status,
		StatusId:           evt.StatusID,
		Acl:                acl,
		MainDocument:       mainDoc,
		MainDocumentType:   evt.MainDocumentType,
		Language:           evt.Language,
		OldLanguage:        evt.OldLanguage,
		SystemState:        evt.SystemState,
		WorkflowState:      evt.WorkflowStep,
		WorkflowCheckpoint: evt.WorkflowCheckpoint,
		AttachedObjects:    evt.AttachedObjects,
		DetachedObjects:    evt.DetachedObjects,
		DeleteRecordId:     evt.DeleteRecordID,
		Timespans:          TimespanTuplesToRPC(evt.Timespans),
		Labels:             evt.Labels,
		SchemaGeneration:   evt.SchemaGeneration,

		RestoredFromDeleteRecordId: evt.RestoredFromRecord,
		RestoredFromNonce:          restoredFrom,
	}
}

func TimespanFromRPC(ts *repository.Timespan) (Timespan, error) {
	var z Timespan

	from, err := time.Parse(time.RFC3339, ts.From)
	if err != nil {
		return z, fmt.Errorf(
			"invalid Timespan.from: %w", err)
	}

	to, err := time.Parse(time.RFC3339, ts.To)
	if err != nil {
		return z, fmt.Errorf(
			"invalid Timespan.to: %w", err)
	}

	return Timespan{
		From: from,
		To:   to,
	}, nil
}

func TimespanTuplesToRPC(tuples [][2]time.Time) []*repository.Timespan {
	if tuples == nil {
		return nil
	}

	spans := make([]*repository.Timespan, len(tuples))

	for i := range tuples {
		spans[i] = &repository.Timespan{
			From: tuples[i][0].Format(time.RFC3339),
			To:   tuples[i][1].Format(time.RFC3339),
		}
	}

	return spans
}

func TimespanTuplesFromRPC(spans []*repository.Timespan) ([][2]time.Time, error) {
	if spans == nil {
		return nil, nil
	}

	tuples := make([][2]time.Time, len(spans))

	for i := range spans {
		from, err := time.Parse(time.RFC3339, spans[i].From)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid 'from' value %q for timespan %d: %w",
				spans[i].From, i+1, err)
		}

		to, err := time.Parse(time.RFC3339, spans[i].To)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid 'to' value %q for timespan %d: %w",
				spans[i].To, i+1, err)
		}

		tuples[i] = [2]time.Time{from, to}
	}

	return tuples, nil
}

// Evict implements repository.Documents.
func (a *DocumentsService) Evict(
	_ context.Context, _ *repository.EvictRequest,
) (*repository.EvictResponse, error) {
	return nil, rpc.Errorf(connect.CodeUnimplemented, "not implemented")
}

// Delete implements repository.Documents.
func (a *DocumentsService) Delete(
	ctx context.Context, req *repository.DeleteDocumentRequest,
) (*repository.DeleteDocumentResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireAnyScope(ctx,
		ScopeDocumentDelete, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if req.IfMatch < -1 {
		return nil, rpc.InvalidArgument("if_match",
			"cannot be less than -1")
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, WritePermission)
	if rpc.IsCode(err, connect.CodeNotFound) {
		// Treat a delete of a document that doesn't exist as ok.
		return &repository.DeleteDocumentResponse{}, nil
	} else if err != nil {
		return nil, err
	}

	err = a.store.Delete(ctx, DeleteRequest{
		UUID:      docUUID,
		Updated:   time.Now(),
		Updater:   auth.Claims.Subject,
		Meta:      req.Meta,
		IfMatch:   req.IfMatch,
		LockToken: req.LockToken,
	})

	switch {
	case IsStoreErrorCode(err, ErrCodeFailedPrecondition):
		return nil, rpc.FailedPreconditionf("%w", err)
	case IsStoreErrorCode(err, ErrCodeDocumentLock):
		return nil, rpc.FailedPreconditionf("the document is locked by someone else")
	case IsStoreErrorCode(err, ErrCodeDeleteLock):
		// Treating a delete call as a success if the delete already is
		// in progress.
		return &repository.DeleteDocumentResponse{}, nil
	case err != nil:
		return nil, rpc.Internalf(
			"failed to delete document from data store: %w", err)
	}

	return &repository.DeleteDocumentResponse{}, nil
}

// ListDeleted implements repository.Documents.
func (a *DocumentsService) ListDeleted(
	ctx context.Context, req *repository.ListDeletedRequest,
) (*repository.ListDeletedResponse, error) {
	_, err := RequireAnyScope(ctx,
		ScopeDocumentRestore,
		ScopeDocumentAdmin,
		ScopeDocumentPurge,
	)
	if err != nil {
		return nil, err
	}

	var (
		docUUID    *uuid.UUID
		beforeTime *time.Time
	)

	if req.Uuid != "" {
		u, err := uuid.Parse(req.Uuid)
		if err != nil {
			return nil, rpc.InvalidArgument(
				"uuid", err.Error())
		}

		docUUID = &u
	}

	tz := time.UTC

	if req.Timezone != "" {
		l, err := time.LoadLocation(req.Timezone)
		if err != nil {
			return nil, rpc.InvalidArgument(
				"timezone", "unknown timezone")
		}

		tz = l
	}

	if req.BeforeDate != "" {
		t, err := time.ParseInLocation("2006-01-02", req.BeforeDate, tz)
		if err != nil {
			return nil, rpc.InvalidArgument(
				"start_at_date", err.Error())
		}

		beforeTime = &t
	}

	deleted, err := a.store.ListDeleteRecords(ctx, docUUID, req.BeforeId, beforeTime)
	if err != nil {
		return nil, rpc.Internalf("failed to list delete records: %w", err)
	}

	res := repository.ListDeletedResponse{
		Deletes: make([]*repository.DeleteRecord, len(deleted)),
	}

	for i, d := range deleted {
		r := repository.DeleteRecord{
			Id:       d.ID,
			Uuid:     d.UUID.String(),
			Uri:      d.URI,
			Type:     d.Type,
			Language: d.Language,
			Version:  d.Version,
			Created:  d.Created.Format(time.RFC3339),
			Creator:  d.Creator,
			Meta:     d.Meta,
		}

		if d.Finalised != nil {
			r.Finalised = d.Finalised.Format(time.RFC3339)
		}

		if d.Purged != nil {
			r.Purged = d.Purged.Format(time.RFC3339)
		}

		res.Deletes[i] = &r
	}

	return &res, nil
}

// Restore implements repository.Documents.
func (a *DocumentsService) Restore(
	ctx context.Context, req *repository.RestoreRequest,
) (*repository.RestoreResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRestore,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if req.Uuid == "" {
		return nil, rpc.RequiredArgument("uuid")
	}

	if req.DeleteRecordId == 0 {
		return nil, rpc.RequiredArgument("delete_record_id")
	}

	docUUID, err := uuid.Parse(req.Uuid)
	if err != nil {
		return nil, rpc.InvalidArgument(
			"uuid", err.Error())
	}

	err = verifyACLParam(req.Acl)
	if err != nil {
		return nil, err
	}

	acl := aclListFromRPC(req.Acl, auth.Claims.Subject)

	err = a.store.RestoreDocument(ctx,
		docUUID, req.DeleteRecordId,
		auth.Claims.Subject, acl)

	switch {
	case IsStoreErrorCode(err, ErrCodeExists):
		return nil, rpc.AlreadyExists(err.Error())
	case IsStoreErrorCode(err, ErrCodeFailedPrecondition):
		return nil, rpc.FailedPreconditionf("%w", err)
	case IsStoreErrorCode(err, ErrCodeBadRequest):
		return nil, rpc.Errorf(connect.CodeInvalidArgument, "%w", err)
	case IsStoreErrorCode(err, ErrCodeNotFound):
		return nil, rpc.NotFound(err.Error())
	case err != nil:
		return nil, rpc.Internalf(
			"failed to start restore process: %v", err)
	}

	return &repository.RestoreResponse{}, nil
}

// Purge implements repository.Documents.
func (a *DocumentsService) Purge(
	ctx context.Context, req *repository.PurgeRequest,
) (*repository.PurgeResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentPurge,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if req.Uuid == "" {
		return nil, rpc.RequiredArgument("uuid")
	}

	if req.DeleteRecordId == 0 {
		return nil, rpc.RequiredArgument("delete_record_id")
	}

	docUUID, err := uuid.Parse(req.Uuid)
	if err != nil {
		return nil, rpc.InvalidArgument(
			"uuid", err.Error())
	}

	err = a.store.PurgeDocument(ctx,
		docUUID, req.DeleteRecordId,
		auth.Claims.Subject)

	switch {
	case IsStoreErrorCode(err, ErrCodeFailedPrecondition):
		return nil, rpc.FailedPreconditionf("%w", err)
	case IsStoreErrorCode(err, ErrCodeNotFound):
		return nil, rpc.NotFound(err.Error())
	case err != nil:
		return nil, rpc.Internalf(
			"failed to start purge process: %v", err)
	}

	return &repository.PurgeResponse{}, nil
}

func parseSubsetExpressions(
	expressions []string,
) ([]*newsdoc.ValueExtractor, error) {
	if len(expressions) == 0 {
		return nil, nil
	}

	extractors := make([]*newsdoc.ValueExtractor, len(expressions))

	for i, expr := range expressions {
		ve, err := newsdoc.ValueExtractorFromString(expr)
		if err != nil {
			return nil, rpc.InvalidArgument(
				fmt.Sprintf("subset[%d]", i), err.Error())
		}

		extractors[i] = ve
	}

	return extractors, nil
}

func collectSubset(
	doc newsdoc.Document, extractors []*newsdoc.ValueExtractor,
) []*repository.ExtractedValues {
	var result []*repository.ExtractedValues

	for ie, ve := range extractors {
		items := ve.Collect(doc)

		for _, item := range items {
			values := make(
				map[string]*repository.ExtractedValue, len(item),
			)

			for key, nev := range item {
				ev := &repository.ExtractedValue{
					Value:      nev.Value,
					Annotation: nev.Annotation,
					Role:       nev.Role,
				}

				if nev.Block != nil {
					ev.Block = rpcdoc.BlockToRPC(*nev.Block)
				}

				values[key] = ev
			}

			result = append(result, &repository.ExtractedValues{
				Extractor: int64(ie),
				Values:    values,
			})
		}
	}

	return result
}

// Get implements repository.Documents.
func (a *DocumentsService) Get(
	ctx context.Context, req *repository.GetDocumentRequest,
) (*repository.GetDocumentResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	requireMetaDoc := req.MetaDocument == repository.GetMetaDoc_META_ONLY
	includeMetaDoc := requireMetaDoc ||
		req.MetaDocument == repository.GetMetaDoc_META_INCLUDE

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentRead, ScopeDocumentReadAll,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if req.Version < 0 {
		return nil, rpc.InvalidArgument("version",
			"cannot be a negative number")
	}

	if req.Lock != nil && req.Lock.Ttl == 0 {
		return nil, rpc.RequiredArgument("lock.ttl")
	}

	if req.Version > 0 && req.Status != "" {
		return nil, rpc.InvalidArgument("status",
			"status cannot be specified together with a version")
	}

	if req.MetaDocumentVersion > 0 && req.Status != "" {
		return nil, rpc.InvalidArgument("status",
			"status cannot be specified together with a meta document version")
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	extractors, err := parseSubsetExpressions(req.Subset)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, ReadPermission)
	if err != nil {
		return nil, err
	}

	if req.Lock != nil {
		err = a.accessCheck(ctx, auth, docUUID, WritePermission)
		if err != nil {
			return nil, err
		}
	}

	// TODO: This is a bit wasteful to request for all document loads.
	meta, err := a.store.GetDocumentMeta(ctx, docUUID)
	if IsStoreErrorCode(err, ErrCodeNotFound) {
		return nil, rpc.NotFound("the document doesn't exist")
	} else if err != nil {
		return nil, rpc.Internalf(
			"failed to load document metadata: %w", err)
	}

	if meta.SystemLock != "" {
		return nil, rpc.FailedPreconditionf(
			"document is locked for %q", meta.SystemLock)
	}

	var lockGrant *repository.LockGrant

	if req.Lock != nil {
		exclusivity, err := lockExclusivityFromRPC(req.Lock.Exclusivity)
		if err != nil {
			return nil, rpc.InvalidArgument("lock.exclusivity", err.Error())
		}

		lock, err := a.store.Lock(ctx, LockRequest{
			UUID:        docUUID,
			TTL:         req.Lock.Ttl,
			URI:         auth.Claims.Subject,
			App:         req.Lock.App,
			Comment:     req.Lock.Comment,
			Exclusivity: exclusivity,
		})

		switch {
		case IsStoreErrorCode(err, ErrCodeDeleteLock), IsStoreErrorCode(err, ErrCodeNotFound):
			return nil, rpc.FailedPreconditionf("could not find the document")
		case IsStoreErrorCode(err, ErrCodeBadRequest):
			return nil, rpc.Errorf(connect.CodeInvalidArgument, "%w", err)
		case IsStoreErrorCode(err, ErrCodeDocumentLock):
			return nil, lockConflictError(err, "the document is locked")
		case err != nil:
			return nil, rpc.Internalf("could not obtain lock: %w", err)
		}

		lockGrant = &repository.LockGrant{
			Token:   lock.Token,
			Expires: lock.Expires.Format(time.RFC3339),
		}
	}

	var (
		version     int64
		metaVersion int64
	)

	if req.MetaDocumentVersion > 0 {
		metaVersion = req.MetaDocumentVersion
	}

	switch {
	case req.Version > 0:
		version = req.Version
	case req.Status != "":
		status, ok := meta.Statuses[req.Status]
		if !ok {
			return nil, rpc.NotFound(
				"no such status set for the document")
		}

		version = status.Version
		if version == -1 {
			return nil, rpc.NotFound(
				"no such status set for the document")
		}

		switch {
		case requireMetaDoc && status.MetaDocVersion == 0:
			return nil, rpc.NotFound(
				"no meta document was set for that status")
		case status.MetaDocVersion == 0:
			// Signal that no meta document was present when the
			// status was set.
			metaVersion = -1
		default:
			metaVersion = status.MetaDocVersion
		}
	default:
		version = meta.CurrentVersion
	}

	res := repository.GetDocumentResponse{
		Version:        version,
		IsMetaDocument: meta.MainDocument != "",
		MainDocument:   meta.MainDocument,
		Lock:           lockGrant,
	}

	if req.MetaDocument != repository.GetMetaDoc_META_ONLY {
		doc, _, err := a.store.GetDocument(ctx, docUUID, version)
		if IsStoreErrorCode(err, ErrCodeNotFound) {
			return nil, rpc.NotFound("no such version")
		} else if err != nil {
			return nil, rpc.Internalf(
				"failed to load document version: %w", err)
		}

		if doc.Language == "" {
			doc.Language = a.defaultLanguage
		}

		if len(extractors) > 0 {
			res.Subset = collectSubset(*doc, extractors)
		} else {
			res.Document = rpcdoc.DocumentToRPC(*doc)
		}
	}

	if includeMetaDoc && metaVersion != -1 {
		metaUUID, _ := metaIdentity(docUUID)

		doc, v, err := a.store.GetDocument(ctx, metaUUID, metaVersion)

		switch {
		case IsStoreErrorCode(err, ErrCodeNotFound) && !requireMetaDoc:
		case IsStoreErrorCode(err, ErrCodeNotFound) && requireMetaDoc:
			return nil, rpc.NotFound("no meta document present")
		case err != nil:
			return nil, rpc.Internalf(
				"failed to load meta document: %w", err)
		default:
			res.Meta = &repository.MetaDocument{
				Document: rpcdoc.DocumentToRPC(*doc),
				Version:  v,
			}
		}
	}

	return &res, nil
}

// BulkGet implements repository.Documents.
func (a *DocumentsService) BulkGet(
	ctx context.Context, req *repository.BulkGetRequest,
) (*repository.BulkGetResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRead, ScopeDocumentReadAll,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	if len(req.Documents) == 0 {
		return nil, rpc.RequiredArgument("documents")
	}

	if len(req.Documents) > 200 {
		return nil, rpc.InvalidArgument("documents",
			"bulk loading of more than 200 documents is not allowed")
	}

	extractors, err := parseSubsetExpressions(req.Subset)
	if err != nil {
		return nil, err
	}

	refs := make([]BulkGetReference, len(req.Documents))
	uuids := make([]uuid.UUID, len(req.Documents))

	for i, ref := range req.Documents {
		if ref.Uuid == "" {
			return nil, rpc.RequiredArgument(
				fmt.Sprintf("documents.%d.uuid", i))
		}

		docUUID, err := uuid.Parse(ref.Uuid)
		if err != nil {
			return nil, rpc.InvalidArgument(
				fmt.Sprintf("documents.%d.uuid", i), err.Error())
		}

		if ref.Version < 0 {
			return nil, rpc.InvalidArgument(
				fmt.Sprintf("documents.%d.version", i),
				"cannot be a negative number")
		}

		uuids[i] = docUUID
		refs[i] = BulkGetReference{
			UUID:    docUUID,
			Version: ref.Version,
		}
	}

	aclBypass := auth.Claims.HasAnyScope(
		ScopeDocumentReadAll, ScopeDocumentAdmin)

	// If the caller doesn't have an ACL bypassing permission we filter down
	// the given UUIDs to the ones they have permission to.
	if !aclBypass {
		permitted := make(map[uuid.UUID]bool, len(uuids))

		ident := append([]string{auth.Claims.Subject}, auth.Claims.Units...)

		p, err := a.store.BulkCheckPermissions(ctx,
			BulkCheckPermissionRequest{
				UUIDs:       uuids,
				GranteeURIs: ident,
				Permissions: []Permission{ReadPermission},
			})
		if err != nil {
			return nil, rpc.Internalf("check ACL access: %v", err)
		}

		for _, id := range p {
			permitted[id] = true
		}

		accepted := make([]BulkGetReference, 0, len(req.Documents))

		for _, ref := range refs {
			if !permitted[ref.UUID] {
				continue
			}

			accepted = append(accepted, ref)
		}

		refs = accepted
	}

	docs, err := a.store.BulkGetDocuments(ctx, refs)
	if err != nil {
		return nil, rpc.Internalf("load documents: %w", err)
	}

	resp := repository.BulkGetResponse{
		Items: make([]*repository.BulkGetItem, len(docs)),
	}

	// TODO: return a partial flag to inform the user when they didn't get
	// all the requested documents. This could be caused by permission
	// filtering or documents that have been deleted.

	for i, d := range docs {
		item := &repository.BulkGetItem{
			Uuid:    d.UUID.String(),
			Version: d.Version,
		}

		if len(extractors) > 0 {
			item.Subset = collectSubset(d.Document, extractors)
		} else {
			item.Document = rpcdoc.DocumentToRPC(d.Document)
		}

		resp.Items[i] = item
	}

	return &resp, nil
}

// GetHistory implements repository.Documents.
func (a *DocumentsService) GetHistory(
	ctx context.Context, req *repository.GetHistoryRequest,
) (*repository.GetHistoryResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentRead, ScopeDocumentReadAll,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, ReadPermission)
	if err != nil {
		return nil, err
	}

	if req.Before != 0 && req.Before < 2 {
		return nil, rpc.InvalidArgument("before",
			"cannot be non-zero and less that 2")
	}

	history, err := a.store.GetVersionHistory(
		ctx, docUUID, req.Before, 10, req.LoadStatuses,
	)
	if IsStoreErrorCode(err, ErrCodeNotFound) {
		return nil, rpc.NotFound("no such version")
	}

	var res repository.GetHistoryResponse

	for _, up := range history {
		v := repository.DocumentVersion{
			Version:  up.Version,
			Created:  up.Created.Format(time.RFC3339),
			Creator:  up.Creator,
			Meta:     up.Meta,
			Statuses: make(map[string]*repository.DocumentStatuses),
		}

		for name, items := range up.Statuses {
			var r repository.DocumentStatuses

			for i := range items {
				r.Items = append(r.Items, StatusToRPC(items[i]))
			}

			v.Statuses[name] = &r
		}

		res.Versions = append(res.Versions, &v)
	}

	return &res, nil
}

func StatusToRPC(status Status) *repository.Status {
	return &repository.Status{
		Id:             status.ID,
		Version:        status.Version,
		Creator:        status.Creator,
		Created:        status.Created.Format(time.RFC3339),
		Meta:           status.Meta,
		MetaDocVersion: status.MetaDocVersion,
	}
}

func StatusHeadToRPCStatus(status StatusHead) *repository.Status {
	return &repository.Status{
		Id:             status.ID,
		Version:        status.Version,
		Creator:        status.Creator,
		Created:        status.Created.Format(time.RFC3339),
		Meta:           status.Meta,
		MetaDocVersion: status.MetaDocVersion,
	}
}

func (a *DocumentsService) accessCheck(
	ctx context.Context,
	auth *elephantine.AuthInfo, docUUID uuid.UUID,
	permissions ...Permission,
) error {
	if auth.Claims.HasAnyScope(ScopeDocumentAdmin) {
		return nil
	}

	if slices.Contains(permissions, ReadPermission) &&
		auth.Claims.HasScope(ScopeDocumentReadAll) {
		return nil
	}

	if slices.Contains(permissions, MetaWritePermission) &&
		auth.Claims.HasScope(ScopeMetaDocumentWriteAll) {
		return nil
	}

	// Guard against ScopeMetaDocumentWriteAll giving the permission to
	// create normal documents.
	normalWrite := !slices.Contains(permissions, MetaWritePermission) &&
		slices.Contains(permissions, WritePermission)
	if normalWrite {
		_, err := RequireDocumentScope(ctx, docUUID.String(),
			ScopeDocumentWrite, ScopeDocumentAdmin)
		if err != nil {
			return err
		}
	}

	access, err := a.store.CheckPermissions(ctx, CheckPermissionRequest{
		UUID: docUUID,
		GranteeURIs: append([]string{auth.Claims.Subject},
			auth.Claims.Units...),
		Permissions: permissions,
	})
	if err != nil {
		return rpc.Internalf(
			"failed to check document permissions: %w", err)
	}

	switch access {
	case PermissionCheckNoSuchDocument:
		return rpc.NotFound("no such document")
	case PermissionCheckDenied:
		names := make([]string, len(permissions))

		for i := range permissions {
			names[i] = permissions[i].Name()
		}

		return rpc.PermissionDeniedf(
			"no %s permission for the document",
			strings.Join(names, " or "))
	case PermissionCheckSystemLock:
		return rpc.FailedPreconditionf(
			"the document is temporarily locked by the system")
	case PermissionCheckAllowed:
	}

	return nil
}

// GetMeta implements repository.Documents.
func (a *DocumentsService) GetMeta(
	ctx context.Context, req *repository.GetMetaRequest,
) (*repository.GetMetaResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentRead, ScopeDocumentReadAll,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, ReadPermission)
	if err != nil {
		return nil, err
	}

	meta, err := a.store.GetDocumentMeta(ctx, docUUID)
	if IsStoreErrorCode(err, ErrCodeNotFound) {
		return nil, rpc.NotFound("the document doesn't exist")
	} else if err != nil {
		return nil, rpc.Internalf("failed to load basic metadata: %w", err)
	}

	return &repository.GetMetaResponse{
		Meta: DocumentMetaToRPC(meta),
	}, nil
}

func validateRequiredUUIDParam(v string) (uuid.UUID, error) {
	if v == "" {
		return uuid.Nil, rpc.RequiredArgument("uuid")
	}

	u, err := uuid.Parse(v)
	if err != nil {
		return uuid.Nil, rpc.InvalidArgument("uuid", err.Error())
	}

	return u, nil
}

// Update implements repository.Documents.
func (a *DocumentsService) Update(
	ctx context.Context, req *repository.UpdateRequest,
) (*repository.UpdateResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid)

	if req.Document != nil {
		elephantine.SetLogMetadata(ctx,
			elephantine.LogKeyDocumentType, req.Document.Type)
		elephantine.SetLogMetadata(ctx,
			elephantine.LogKeyDocumentTitle, req.Document.Title)
	}

	// A single update is about one document, so a write scope restricted
	// to it is enough; BulkUpdate isn't, and refuses one.
	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentWrite, ScopeDocumentAdmin,
		ScopeMetaDocumentWriteAll,
	)
	if err != nil {
		return nil, err
	}

	err = a.verifyUpdateRequests(ctx, auth,
		[]*repository.UpdateRequest{req})
	if err != nil {
		return nil, err
	}

	up, err := a.buildUpdateRequest(ctx, auth, req)
	if err != nil {
		return nil, err
	}

	res, err := a.store.Update(ctx, a.workflows, []*UpdateRequest{up})
	if err != nil {
		return nil, rpcErrorFromDocumentUpdateError(err)
	}

	return &repository.UpdateResponse{
		Uuid:    res[0].UUID.String(),
		Version: res[0].Version,
	}, nil
}

// BulkUpdate implements repository.Documents.
func (a *DocumentsService) BulkUpdate(
	ctx context.Context,
	req *repository.BulkUpdateRequest,
) (*repository.BulkUpdateResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentWrite, ScopeDocumentAdmin,
		ScopeMetaDocumentWriteAll,
	)
	if err != nil {
		return nil, err
	}

	err = a.verifyUpdateRequests(ctx, auth, req.Updates)
	if err != nil {
		return nil, err
	}

	var updates []*UpdateRequest

	dedupe := make(map[string]bool)

	for _, update := range req.Updates {
		isDuplicate := dedupe[update.Uuid]
		if isDuplicate {
			return nil, rpc.InvalidArgument("updates",
				"a document can only be updated once in a batch")
		}

		dedupe[update.Uuid] = true

		up, err := a.buildUpdateRequest(ctx, auth, update)
		if err != nil {
			return nil, err
		}

		updates = append(updates, up)
	}

	res, err := a.store.Update(ctx, a.workflows, updates)
	if err != nil {
		return nil, rpcErrorFromDocumentUpdateError(err)
	}

	var resp repository.BulkUpdateResponse

	for i := range res {
		resp.Updates = append(resp.Updates,
			&repository.UpdateResponse{
				Uuid:    res[i].UUID.String(),
				Version: res[i].Version,
			})
	}

	return &resp, nil
}

func rpcErrorFromDocumentUpdateError(err error) error {
	switch {
	case IsStoreErrorCode(err, ErrCodeOptimisticLock):
		return rpc.FailedPreconditionf("%w", err)
	case IsStoreErrorCode(err, ErrCodeBadRequest):
		return rpc.InvalidArgument("document", err.Error())
	case IsStoreErrorCode(err, ErrCodeFailedPrecondition):
		return rpc.FailedPreconditionf("%w", err)
	case IsStoreErrorCode(err, ErrCodePermissionDenied):
		return rpc.PermissionDeniedf("%w", err)
	case IsStoreErrorCode(err, ErrCodeDeleteLock):
		return rpc.FailedPreconditionf("%w", err)
	case IsStoreErrorCode(err, ErrCodeNotFound):
		return rpc.NotFound(err.Error())
	case IsStoreErrorCode(err, ErrCodeSystemLock):
		return rpc.FailedPreconditionf("%w", err)
	case IsStoreErrorCode(err, ErrCodeDuplicateURI):
		return rpc.AlreadyExists(err.Error())
	case IsStoreErrorCode(err, ErrCodeDocumentLock):
		// Callers have matched on the text "document locked" from the
		// time this was answered with internal, so keep it.
		var conflict *LockConflictError
		if !errors.As(err, &conflict) {
			// A stale token: there is no holder to describe.
			return rpc.FailedPreconditionf("%w", err)
		}

		return lockConflictError(err, "document locked")
	case err != nil:
		return rpc.Internalf(
			"failed to update document: %w", err)
	}

	return nil
}

func (a *DocumentsService) buildUpdateRequest(
	ctx context.Context,
	auth *elephantine.AuthInfo,
	req *repository.UpdateRequest,
) (*UpdateRequest, error) {
	docUUID := uuid.MustParse(req.Uuid)
	updater := auth.Claims.Subject
	updated := time.Now()

	if req.ImportDirective != nil {
		id := req.ImportDirective

		if id.OriginalCreator != "" {
			updater = req.ImportDirective.OriginalCreator
		}

		if id.OriginallyCreated != "" {
			t, err := time.Parse(time.RFC3339, id.OriginallyCreated)
			if err != nil {
				return nil, rpc.InvalidArgument(
					"import_directive.originally_created",
					fmt.Sprintf("invalid date: %v", err),
				)
			}

			updated = t
		}
	}

	up := UpdateRequest{
		UUID:            docUUID,
		Updated:         updated,
		Updater:         updater,
		Meta:            req.Meta,
		Status:          RPCToStatusUpdate(req.Status),
		IfMatch:         req.IfMatch,
		LockToken:       req.LockToken,
		IfWorkflowState: req.IfWorkflowState,
		IfStatusHeads:   req.IfStatusHeads,
		DetachObjects:   req.DetachObjects,
	}

	if len(req.AttachObjects) > 0 {
		up.AttachObjects = make(map[string]Upload, len(req.AttachObjects))

		for name, idStr := range req.AttachObjects {
			id, err := uuid.Parse(idStr)
			if err != nil {
				return nil, rpc.InvalidArgumentf(
					"attach_objects",
					"invalid UUID for object %q: %v",
					name, err,
				)
			}

			up.AttachObjects[name] = Upload{
				ID:        id,
				CreatedBy: updater,
				CreatedAt: updated,
			}
		}
	}

	if req.Document != nil {
		doc := rpcdoc.DocumentFromRPC(req.Document)

		doc.UUID = docUUID.String()

		doc.Language = strings.ToLower(doc.Language)

		validationResult, err := a.validator.ValidateDocument(ctx, &doc)
		if err != nil {
			return nil, rpc.Internalf("unable to validate document %w", err)
		}

		if len(validationResult) > 0 {
			err := rpc.Errorf(connect.CodeInvalidArgument,
				"the document had %d validation errors, the first one is: %v",
				len(validationResult), validationResult[0].String())

			err = rpc.WithMeta(err, "err_count",
				strconv.Itoa(len(validationResult)))

			for i := range validationResult {
				err = rpc.WithMeta(err, strconv.Itoa(i),
					validationResult[i].String())
			}

			return nil, err
		}

		up.SchemaGeneration = a.validator.ActiveGenerationID()

		up.Document = &doc

		if isMetaURI(up.Document.URI) {
			mainDoc, err := parseMetaURI(up.Document.URI)
			if err != nil {
				return nil, rpc.InvalidArgument(
					"document.uri", err.Error())
			}

			up.MainDocument = &mainDoc
		}
	}

	if req.UpdateMetaDocument {
		id, uri := metaIdentity(docUUID)

		up.UUID = id
		up.Document.UUID = id.String()
		up.Document.URI = uri
		up.MainDocument = &docUUID
	}

	isMeta := up.MainDocument != nil

	if !isMeta {
		up.ACL = aclListFromRPC(req.Acl, auth.Claims.Subject)

		up.DefaultACL = append(up.DefaultACL, ACLEntry{
			URI:         updater,
			Permissions: []string{"r", "w"},
		})

		if updater != auth.Claims.Subject {
			up.DefaultACL = append(up.DefaultACL, ACLEntry{
				URI:         auth.Claims.Subject,
				Permissions: []string{"r", "w"},
			})
		}
	}

	return &up, nil
}

func aclListFromRPC(acl []*repository.ACLEntry, callerSubject string) []ACLEntry {
	list := make([]ACLEntry, len(acl))

	for i, e := range acl {
		uri := e.Uri
		if uri == "" {
			uri = callerSubject
		}

		list[i] = ACLEntry{
			URI:         uri,
			Permissions: e.Permissions,
		}
	}

	return list
}

// verifyUpdateRequests verifies that a set of update request are correct, and
// that the user has the necessary permissions for making the updates. The
// caller has already checked the scopes.
func (a *DocumentsService) verifyUpdateRequests(
	ctx context.Context,
	auth *elephantine.AuthInfo,
	updates []*repository.UpdateRequest,
) error {
	for _, req := range updates {
		err := a.verifyUpdateRequest(ctx, auth, req)
		if err != nil {
			return err
		}
	}

	return nil
}

var objectNameDisallowed = regexp.MustCompile(`[^a-z-]`)

func (a *DocumentsService) verifyUpdateRequest(
	ctx context.Context,
	auth *elephantine.AuthInfo,
	req *repository.UpdateRequest,
) error {
	if req.ImportDirective != nil && !auth.Claims.HasAnyScope(
		ScopeDocumentImport, ScopeDocumentAdmin) {
		return rpc.PermissionDeniedf(
			"no import directive permission")
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return err
	}

	isMeta := req.UpdateMetaDocument ||
		(req.Document != nil && isMetaURI(req.Document.Uri))

	if isMeta {
		err := a.verifyMetaDocumentUpdate(ctx, req, docUUID)
		if err != nil {
			return err
		}
	} else {
		// Load the meta type for the document as we want to check that
		// this update doesn't change a document from a meta document to
		// a normal document.
		mt, err := a.store.GetMetaTypeForDocument(ctx, docUUID)
		if err != nil {
			return rpc.Internalf(
				"could not get meta type for document: %w", err)
		}

		if mt.IsMetaDocument {
			return rpc.Errorf(connect.CodeInvalidArgument,
				"meta documents cannot be turned into normal documents")
		}
	}

	if req.Document == nil {
		switch {
		case len(req.Status) == 0 && len(req.Acl) == 0:
			return rpc.InvalidArgument(
				"document",
				"required when no status or ACL updates are included")
		case len(req.AttachObjects) > 0:
			return rpc.InvalidArgument("attach_objects",
				"objects can only be attached when creating or updating the document")
		case len(req.DetachObjects) > 0:
			return rpc.InvalidArgument("detach_objects",
				"objects can only be detached updating the document")
		}
	}

	for name := range req.AttachObjects {
		disallowed := objectNameDisallowed.FindString(name)
		if disallowed != "" {
			return rpc.InvalidArgumentf("attach_objects",
				"invalid character %q in object name", disallowed)
		}
	}

	if req.IfMatch < -1 {
		return rpc.InvalidArgument("if_match",
			"cannot be less than -1")
	}

	var docType string

	//nolint: nestif
	if req.Document != nil {
		req.Document.Uuid = strings.ToLower(req.Document.Uuid)
		docType = req.Document.Type

		if req.Document.Uuid == "" {
			req.Document.Uuid = docUUID.String()
		} else if req.Document.Uuid != docUUID.String() {
			return rpc.InvalidArgument("document.uuid",
				"the document must have the same UUID as the request uuid")
		}

		if req.Document.Uri == "" {
			return rpc.RequiredArgument("document.uri")
		}

		if req.Document.Language == "" {
			req.Document.Language = a.defaultLanguage
		}

		_, err := langos.GetLanguage(req.Document.Language)
		if err != nil {
			return rpc.InvalidArgument("document.language",
				err.Error())
		}
	} else if len(req.Status) > 0 {
		// We need to know the document type if we're to set statuses.
		t, err := a.store.GetTypeOfDocument(ctx, docUUID)
		if IsStoreErrorCode(err, ErrCodeNotFound) {
			return rpc.NotFound("cannot set the status of a document that doesn't exist")
		} else if err != nil {
			return rpc.Internalf("check type of document: %w", err)
		}

		docType = t
	}

	for i, s := range req.Status {
		if s == nil {
			return rpc.InvalidArgument(
				fmt.Sprintf("status.%d", i),
				"a status cannot be nil")
		}

		if s.Name == "" {
			return rpc.InvalidArgument(
				fmt.Sprintf("status.%d.name", i),
				"a status cannot have an empty name")
		}

		if s.Version < -1 {
			return rpc.InvalidArgument(
				fmt.Sprintf("status.%d.version", i),
				"must be -1 or greater",
			)
		}

		if req.Document == nil && s.Version == 0 {
			return rpc.InvalidArgument(
				fmt.Sprintf("status.%d.version", i),
				"required when no document is included")
		}

		if !a.workflows.HasStatus(docType, s.Name) {
			return rpc.InvalidArgument(
				fmt.Sprintf("status.%d.name", i),
				fmt.Sprintf("unknown status %q for %q",
					s.Name, docType))
		}
	}

	err = verifyACLParam(req.Acl)
	if err != nil {
		return err
	}

	if isMeta {
		// For meta documents the access check is made against the main
		// document, as meta documents don't have ACLs of their own.
		mainUUID, err := parseMetaURI(req.Document.Uri)
		if err != nil {
			return rpc.InvalidArgument(
				"document.uri", err.Error())
		}

		err = a.accessCheck(ctx, auth, mainUUID,
			WritePermission,
			MetaWritePermission,
		)
		if err != nil {
			return err
		}
	} else {
		perm := []Permission{
			WritePermission,
		}

		onlyStatus := len(req.Status) > 0 &&
			req.Document == nil && len(req.Acl) == 0

		// Include the set status permission if the update request only
		// sets statuses.
		if onlyStatus {
			perm = append(perm, SetStatusPermission)
		}

		// Check for ACL permissions, but allow the write if no
		// document is found, as we want to allow the creation of new
		// documents.
		err = a.accessCheck(ctx, auth, docUUID, perm...)
		if err != nil && !rpc.IsCode(err, connect.CodeNotFound) {
			return err
		}
	}

	return nil
}

// Verifies an ACL parameter, error message assumes that the parameter is named
// "acl". If you want to use the function to validate a requets where the ACL
// param has a differen name you have to add an argument for the parameter name.
func verifyACLParam(acl []*repository.ACLEntry) error {
	for i, e := range acl {
		if e == nil {
			return rpc.InvalidArgument(
				fmt.Sprintf("acl.%d", i),
				"an ACL entry cannot be nil")
		}

		for _, p := range e.Permissions {
			if !IsValidPermission(Permission(p)) {
				return rpc.InvalidArgument(
					fmt.Sprintf("acl.%d.permissions", i),
					fmt.Sprintf("%q is not a valid permission", p))
			}
		}
	}

	return nil
}

func (a *DocumentsService) verifyMetaDocumentUpdate(
	ctx context.Context,
	req *repository.UpdateRequest,
	docUUID uuid.UUID,
) error {
	directUpdate := !req.UpdateMetaDocument

	if len(req.Acl) != 0 {
		return rpc.InvalidArgument(
			"acl", "cannot set ACLs on a meta document")
	}

	if len(req.Status) != 0 {
		return rpc.InvalidArgument(
			"status", "cannot set statuses on a meta document")
	}

	if req.IfMatch == 0 {
		return rpc.InvalidArgument(
			"if_match", "is required, updates of the meta document must use optimistic locks")
	}

	if req.Document == nil {
		return rpc.RequiredArgument("document")
	}

	mainUUID := docUUID

	if directUpdate {
		main, err := parseMetaURI(req.Document.Uri)
		if err != nil {
			return rpc.InvalidArgument(
				"document.uri", err.Error())
		}

		mainUUID = main

		metaUUID, _ := metaIdentity(mainUUID)
		if docUUID != metaUUID {
			return rpc.InvalidArgument(
				"uid",
				fmt.Sprintf("uuid must be %s based on the meta URI", metaUUID))
		}
	} else {
		metaURI := metaURI(docUUID)

		if req.Document.Uri != "" && req.Document.Uri != metaURI {
			return rpc.InvalidArgument(
				"document.uri",
				fmt.Sprintf("document URI must be %q or empty", metaURI))
		}

		req.Document.Uri = metaURI
	}

	mt, err := a.store.GetMetaTypeForDocument(ctx, mainUUID)
	if err != nil {
		return rpc.Internalf(
			"could not get meta type for document: %w", err)
	}

	if !mt.Exists {
		return rpc.FailedPreconditionf(
			"main document doesn't exist")
	}

	if mt.IsMetaDocument {
		return rpc.InvalidArgument("update_meta_document",
			"meta documents cannot have meta documents in turn")
	}

	if mt.MetaType == "" {
		return rpc.Errorf(connect.CodeInvalidArgument,
			"document type doesn't have a configured meta document type")
	}

	if req.Document.Type != mt.MetaType {
		return rpc.InvalidArgument("document.type",
			fmt.Sprintf("the meta document type has to be %q", mt.MetaType))
	}

	return nil
}

// Validate implements repository.Documents.
func (a *DocumentsService) Validate(
	ctx context.Context, req *repository.ValidateRequest,
) (*repository.ValidateResponse, error) {
	// Validation is a dry run of the write path, so it takes the same scopes
	// as Update, including a write scope restricted to the supplied
	// document. No ACL check: nothing is read from or written to storage,
	// the caller supplies the document.
	_, err := RequireDocumentScope(ctx, req.GetDocument().GetUuid(),
		ScopeDocumentWrite, ScopeDocumentAdmin,
		ScopeMetaDocumentWriteAll,
	)
	if err != nil {
		return nil, err
	}

	if req.Document == nil {
		return nil, rpc.RequiredArgument("document")
	}

	doc := rpcdoc.DocumentFromRPC(req.Document)

	validationResult, err := a.validator.ValidateDocument(ctx, &doc)
	if err != nil {
		//nolint: wrapcheck
		return nil, err
	}

	var res repository.ValidateResponse

	for _, r := range validationResult {
		res.Errors = append(res.Errors, &repository.ValidationResult{
			Entity: EntityRefToRPC(r.Entity),
			Error:  r.Error,
		})
	}

	return &res, nil
}

// Prune implements repository.Documents.
func (a *DocumentsService) Prune(
	ctx context.Context, req *repository.PruneRequest,
) (*repository.PruneResponse, error) {
	// Pruning produces a document intended to be written, so it takes the
	// same scopes as Update, including a write scope restricted to the
	// supplied document. No ACL check: nothing is read from or written to
	// storage, the caller supplies the document.
	_, err := RequireDocumentScope(ctx, req.GetDocument().GetUuid(),
		ScopeDocumentWrite, ScopeDocumentAdmin,
		ScopeMetaDocumentWriteAll,
	)
	if err != nil {
		return nil, err
	}

	if req.Document == nil {
		return nil, rpc.RequiredArgument("document")
	}

	doc := rpcdoc.DocumentFromRPC(req.Document)

	pruneResult, err := a.validator.PruneDocument(ctx, &doc)
	if err != nil {
		//nolint: wrapcheck
		return nil, err
	}

	var res repository.PruneResponse

	for _, r := range pruneResult {
		res.Errors = append(res.Errors, &repository.ValidationResult{
			Entity: EntityRefToRPC(r.Entity),
			Error:  r.Error,
		})
	}

	if len(res.Errors) == 0 {
		res.Document = rpcdoc.DocumentToRPC(doc)
	}

	return &res, nil
}

func (a *DocumentsService) Lock(
	ctx context.Context, req *repository.LockRequest,
) (*repository.LockResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentWrite, ScopeDocumentDelete, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, WritePermission)
	if err != nil {
		return nil, err
	}

	if req.Ttl == 0 {
		return nil, rpc.RequiredArgument("ttl")
	}

	exclusivity, err := lockExclusivityFromRPC(req.Exclusivity)
	if err != nil {
		return nil, rpc.InvalidArgument("exclusivity", err.Error())
	}

	lock, err := a.store.Lock(ctx, LockRequest{
		UUID:        docUUID,
		TTL:         req.Ttl,
		URI:         auth.Claims.Subject,
		App:         req.App,
		Comment:     req.Comment,
		Exclusivity: exclusivity,
	})

	switch {
	case IsStoreErrorCode(err, ErrCodeDeleteLock), IsStoreErrorCode(err, ErrCodeNotFound):
		return nil, rpc.FailedPreconditionf("could not find the document")
	case IsStoreErrorCode(err, ErrCodeBadRequest):
		return nil, rpc.Errorf(connect.CodeInvalidArgument, "%w", err)
	case IsStoreErrorCode(err, ErrCodeDocumentLock):
		return nil, lockConflictError(err, "the document is locked")
	case err != nil:
		return nil, rpc.Internalf("could not obtain lock: %w", err)
	}

	return &repository.LockResponse{
		Token:   lock.Token,
		Expires: lock.Expires.Format(time.RFC3339),
	}, nil
}

// lockConflictError wraps a LockConflictError as a failed precondition error
// with the message msg and metadata describing the existing lock's holder.
// Clients compare lock_holder_sub against their own subject to distinguish "I
// already hold this" from "held by someone else".
func lockConflictError(err error, msg string) error {
	var conflict *LockConflictError
	if !errors.As(err, &conflict) {
		return rpc.FailedPreconditionf("%s", msg)
	}

	lErr := rpc.WithMeta(
		rpc.FailedPreconditionf("%s", msg),
		"lock_holder_sub", conflict.Holder.URI)

	if conflict.Holder.App != "" {
		lErr = rpc.WithMeta(lErr, "lock_app", conflict.Holder.App)
	}

	if conflict.Holder.Comment != "" {
		lErr = rpc.WithMeta(lErr, "lock_comment", conflict.Holder.Comment)
	}

	if !conflict.Holder.Expires.IsZero() {
		lErr = rpc.WithMeta(lErr, "lock_expires",
			conflict.Holder.Expires.Format(time.RFC3339))
	}

	if conflict.Holder.Exclusivity != "" {
		lErr = rpc.WithMeta(lErr, "lock_exclusivity",
			string(conflict.Holder.Exclusivity))
	}

	return lErr
}

func lockExclusivityFromRPC(
	e repository.LockExclusivity,
) (LockExclusivity, error) {
	switch e {
	case repository.LockExclusivity_LOCK_DOCUMENT:
		return LockExclusivityDocument, nil
	case repository.LockExclusivity_LOCK_STATUS:
		return LockExclusivityStatus, nil
	case repository.LockExclusivity_LOCK_ACL:
		return LockExclusivityACL, nil
	case repository.LockExclusivity_LOCK_EXCLUSIVE:
		return LockExclusivityExclusive, nil
	}

	return "", fmt.Errorf("unknown lock exclusivity value %d", e)
}

func lockExclusivityToRPC(e LockExclusivity) repository.LockExclusivity {
	switch e {
	case LockExclusivityStatus:
		return repository.LockExclusivity_LOCK_STATUS
	case LockExclusivityACL:
		return repository.LockExclusivity_LOCK_ACL
	case LockExclusivityExclusive:
		return repository.LockExclusivity_LOCK_EXCLUSIVE
	case LockExclusivityDocument:
	}

	return repository.LockExclusivity_LOCK_DOCUMENT
}

// ExtendLock extends the expiration of an existing lock.
func (a *DocumentsService) ExtendLock(
	ctx context.Context, req *repository.ExtendLockRequest,
) (*repository.LockResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentWrite, ScopeDocumentDelete, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, WritePermission)
	if err != nil {
		return nil, err
	}

	if req.Ttl == 0 {
		return nil, rpc.RequiredArgument("ttl")
	}

	if req.Token == "" {
		return nil, rpc.RequiredArgument("token")
	}

	lock, err := a.store.UpdateLock(ctx, UpdateLockRequest{
		UUID:  docUUID,
		TTL:   req.Ttl,
		Token: req.Token,
	})

	switch {
	case IsStoreErrorCode(err, ErrCodeDeleteLock), IsStoreErrorCode(err, ErrCodeNotFound):
		return nil, rpc.FailedPreconditionf("could not find the document")
	case IsStoreErrorCode(err, ErrCodeNoSuchLock):
		return nil, rpc.FailedPreconditionf("the document is not locked by anyone")
	case IsStoreErrorCode(err, ErrCodeDocumentLock):
		return nil, rpc.FailedPreconditionf("the doument is locked by someone else")
	case err != nil:
		return nil, rpc.Internalf("could not obtain lock: %w", err)
	}

	return &repository.LockResponse{
		Token: lock.Token,
	}, nil
}

func (a *DocumentsService) Unlock(
	ctx context.Context, req *repository.UnlockRequest,
) (*repository.UnlockResponse, error) {
	elephantine.SetLogMetadata(ctx,
		elephantine.LogKeyDocumentUUID, req.Uuid,
	)

	auth, err := RequireDocumentScope(ctx, req.Uuid,
		ScopeDocumentWrite, ScopeDocumentDelete, ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	docUUID, err := validateRequiredUUIDParam(req.Uuid)
	if err != nil {
		return nil, err
	}

	err = a.accessCheck(ctx, auth, docUUID, WritePermission)
	if err != nil {
		return nil, err
	}

	if req.Token == "" {
		return nil, rpc.RequiredArgument("token")
	}

	err = a.store.Unlock(ctx, docUUID, req.Token)

	switch {
	case IsStoreErrorCode(err, ErrCodeDeleteLock):
		return &repository.UnlockResponse{}, nil
	case IsStoreErrorCode(err, ErrCodeDocumentLock):
		return nil, rpc.FailedPreconditionf("the document is locked by someone else")
	case err != nil:
		return nil, rpc.Internalf("could not unlock document: %w", err)
	}

	return &repository.UnlockResponse{}, nil
}

// GetWithheld implements repository.Documents.
func (a *DocumentsService) GetWithheld(
	ctx context.Context, _ *repository.GetWithheldRequest,
) (*repository.GetWithheldResponse, error) {
	_, err := RequireAnyScope(ctx,
		ScopeDocumentAdmin,
	)
	if err != nil {
		return nil, err
	}

	after := time.Now().Add(-SchedulerRetryWindow)

	scheduled, err := a.sched.GetScheduled(ctx, after, []string{"oc"})
	if err != nil {
		return nil, rpc.Internalf(
			"get scheduled documents: %w", err)
	}

	var res repository.GetWithheldResponse

	for _, sch := range scheduled {
		res.Items = append(res.Items, &repository.ScheduledDocument{
			Uuid:            sch.UUID.String(),
			Type:            sch.Type,
			StatusId:        sch.StatusID,
			DocumentVersion: sch.DocumentVersion,
			PlanningItem:    sch.PlanningItem.String(),
			Assignment:      sch.Assignment.String(),
			Publish:         sch.Publish.Format(time.RFC3339),
			ScheduledBy:     sch.ScheduledBy,
		})
	}

	return &res, nil
}

// CreateUpload implements repository.Documents.
func (a *DocumentsService) CreateUpload(
	ctx context.Context, req *repository.CreateUploadRequest,
) (*repository.CreateUploadResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentAdmin, ScopeAssetUpload,
	)
	if err != nil {
		return nil, err
	}

	if req.Name == "" {
		return nil, rpc.RequiredArgument("name")
	}

	if req.ContentType == "" {
		return nil, rpc.RequiredArgument("content_type")
	}

	upload := Upload{
		ID:        uuid.New(),
		CreatedBy: auth.Claims.Subject,
		CreatedAt: time.Now(),
		Meta: AssetMetadata{
			Filename: req.Name,
			Mimetype: req.ContentType,
			Props:    make(map[string]string),
		},
	}

	if req.Meta != nil {
		maps.Copy(upload.Meta.Props, req.Meta)
	}

	err = a.store.CreateUpload(ctx, upload)
	if err != nil {
		return nil, rpc.Internalf("store upload record: %v", err)
	}

	uploadURL, err := a.assets.CreateUploadURL(ctx, upload.ID)
	if err != nil {
		return nil, rpc.Internalf("create upload URL: %v", err)
	}

	res := repository.CreateUploadResponse{
		Id:  upload.ID.String(),
		Url: uploadURL,
	}

	return &res, nil
}

// GetAttachments implements repository.Documents.
func (a *DocumentsService) GetAttachments(
	ctx context.Context, req *repository.GetAttachmentsRequest,
) (*repository.GetAttachmentsResponse, error) {
	auth, err := RequireAnyScope(ctx,
		ScopeDocumentRead, ScopeDocumentAdmin, ScopeDocumentReadAll,
	)
	if err != nil {
		return nil, err
	}

	if len(req.Documents) == 0 {
		return nil, rpc.RequiredArgument("documents")
	}

	if req.AttachmentName == "" {
		return nil, rpc.RequiredArgument("attachment_name")
	}

	docIDs := make([]uuid.UUID, len(req.Documents))

	for i, id := range req.Documents {
		docID, err := uuid.Parse(id)
		if err != nil {
			return nil, rpc.InvalidArgumentf(
				"documents", "invalid document UUID: %v", err)
		}

		docIDs[i] = docID
	}

	var allowedDocs []uuid.UUID

	permissionBypass := auth.Claims.HasAnyScope(
		ScopeDocumentAdmin,
		ScopeDocumentReadAll,
	)
	if permissionBypass {
		allowedDocs = docIDs
	} else {
		grantees := slices.Clone(auth.Claims.Units)
		grantees = append(grantees, auth.Claims.Subject)

		allowed, err := a.store.BulkCheckPermissions(ctx,
			BulkCheckPermissionRequest{
				UUIDs:       docIDs,
				GranteeURIs: grantees,
				Permissions: []Permission{ReadPermission},
			})
		if err != nil {
			return nil, rpc.Internalf("check permissions: %v", err)
		}

		allowedDocs = allowed
	}

	attachments, err := a.store.GetAttachments(
		ctx,
		allowedDocs,
		req.AttachmentName,
		req.DownloadLink)
	if err != nil {
		return nil, rpc.Internalf("get attachments: %v", err)
	}

	res := repository.GetAttachmentsResponse{
		Attachments: make([]*repository.AttachmentDetails, len(attachments)),
	}

	for i := range attachments {
		res.Attachments[i] = &repository.AttachmentDetails{
			Document:     attachments[i].Document.String(),
			Name:         attachments[i].Name,
			Version:      attachments[i].Version,
			DownloadLink: attachments[i].DownloadLink,
			Filename:     attachments[i].Filename,
			ContentType:  attachments[i].ContentType,
		}
	}

	return &res, nil
}

func EntityRefToRPC(ref []revisor.EntityRef) []*repository.EntityRef {
	var out []*repository.EntityRef

	for _, r := range ref {
		out = append(out, &repository.EntityRef{
			RefType: string(r.RefType),
			Kind:    string(r.BlockKind),
			Index:   int64(r.Index),
			Name:    r.Name,
			Type:    r.Type,
			Rel:     r.Rel,
		})
	}

	return out
}

func RPCToStatusUpdate(update []*repository.StatusUpdate) []StatusUpdate {
	var out []StatusUpdate

	for i := range update {
		if update[i] == nil {
			continue
		}

		out = append(out, StatusUpdate{
			Name:    update[i].Name,
			Version: update[i].Version,
			Meta:    update[i].Meta,
		})
	}

	return out
}
