package repository

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ttab/elephant-repository/internal"
	"github.com/ttab/elephant-repository/planning"
	"github.com/ttab/elephant-repository/postgres"
	"github.com/ttab/elephantine"
	"github.com/ttab/elephantine/pg"
	"github.com/ttab/newsdoc"
	"github.com/ttab/revisor"
)

const (
	elephantCRC     = 3997770000
	LockSigningKeys = elephantCRC + 1
)

type PGDocStoreOptions struct {
	MetricsCalculators []MetricCalculator
	DeleteTimeout      time.Duration
	TypeConfigurations *TypeConfigurations
	DefaultTZ          *time.Location
	// EmitWorkflowEvent re-enables the separate "workflow" outbox event
	// alongside the workflow_state/workflow_checkpoint fields that are
	// folded onto the triggering document or status event. Intended as a
	// transition aid for consumers that still depend on the standalone
	// event; expected to be removed in a future release.
	EmitWorkflowEvent bool
	// EmitACLEvent re-enables the separate "acl" outbox event even when the
	// ACL update accompanies a document version, where it is otherwise
	// folded onto the document event. Intended as a transition aid for
	// consumers that still depend on the standalone event; expected to be
	// removed in a future release.
	EmitACLEvent bool
}

func NewPGDocStore(
	ctx context.Context,
	logger *slog.Logger, pool *pgxpool.Pool,
	assets *AssetBucket,
	options PGDocStoreOptions,
) (*PGDocStore, error) {
	if options.DeleteTimeout == 0 {
		options.DeleteTimeout = 5 * time.Second
	}

	if options.DefaultTZ == nil {
		logger.Warn("running pgstore with fallback to UTC as default timezone")

		options.DefaultTZ = time.UTC
	}

	s := &PGDocStore{
		logger:       logger,
		pool:         pool,
		reader:       postgres.New(pool),
		assets:       assets,
		opts:         options,
		metr:         NewIntrinsicMetrics(logger, options.MetricsCalculators),
		archived:     pg.NewFanOut[ArchivedEvent](NotifyArchived),
		schemas:      pg.NewFanOut[SchemaEvent](NotifySchemasUpdated),
		typeConf:     pg.NewFanOut[TypeConfiguredEvent](NotifyTypeConfigured),
		deprecations: pg.NewFanOut[DeprecationEvent](NotifyDeprecationsUpdated),
		workflows:    pg.NewFanOut[WorkflowEvent](NotifyWorkflowsUpdated),
		eventOutbox:  pg.NewFanOut[int64](NotifyEventOutbox),
		eventlog:     pg.NewFanOut[int64](NotifyEventlog),
	}

	err := s.metr.Setup(ctx, s)
	if err != nil {
		return nil, fmt.Errorf("set up intrinsic metrics: %w", err)
	}

	return s, nil
}

// Interface guard.
var (
	_ DocStore    = &PGDocStore{}
	_ MetricStore = &PGDocStore{}
	_ SchemaStore = &PGDocStore{}
)

type PGDocStore struct {
	logger *slog.Logger
	pool   *pgxpool.Pool
	reader *postgres.Queries
	assets *AssetBucket
	opts   PGDocStoreOptions
	metr   *IntrinsicMetrics

	archived     *pg.FanOut[ArchivedEvent]
	schemas      *pg.FanOut[SchemaEvent]
	typeConf     *pg.FanOut[TypeConfiguredEvent]
	deprecations *pg.FanOut[DeprecationEvent]
	workflows    *pg.FanOut[WorkflowEvent]
	eventOutbox  *pg.FanOut[int64]
	eventlog     *pg.FanOut[int64]
}

// EnsureSocketKey implements DocStore.
func (s *PGDocStore) EnsureSocketKey(ctx context.Context) (*ecdsa.PrivateKey, error) {
	var socketKey *ecdsa.PrivateKey

	err := pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.LockConfigTable(ctx)
		if err != nil {
			return fmt.Errorf("lock config table: %w", err)
		}

		conf, err := q.GetSystemConfig(ctx, "socket_key")
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("read socket key from db: %w", err)
		}

		if len(conf) != 0 {
			socketKey = s.tryToParseECDSAKey(elliptic.P384(), conf,
				"failed to parse stored socket key, regenerating")
		}

		if socketKey == nil {
			key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
			if err != nil {
				return fmt.Errorf("generate socket key: %w", err)
			}

			keyData, err := key.Bytes()
			if err != nil {
				return fmt.Errorf("encode socket key as integer: %w", err)
			}

			err = q.SetSystemConfig(ctx, postgres.SetSystemConfigParams{
				Name:  "socket_key",
				Value: keyData,
			})
			if err != nil {
				return fmt.Errorf("store socket key in db: %w", err)
			}

			socketKey = key
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("ensure key in transaction: %w", err)
	}

	return socketKey, nil
}

func (s *PGDocStore) tryToParseECDSAKey(
	curve elliptic.Curve, data []byte, failLogMsg string,
) *ecdsa.PrivateKey {
	key, err := ecdsa.ParseRawPrivateKey(curve, data)
	if err != nil {
		s.logger.Error(failLogMsg,
			elephantine.LogKeyError, err)

		return nil
	}

	return key
}

// ListDocumentsInTimeRange implements DocStore.
func (s *PGDocStore) ListDocumentsInTimeRange(
	ctx context.Context,
	docType string, span Timespan, labels []string,
) ([]DocumentItem, error) {
	rows, err := s.reader.SelectDocumentsInTimeRange(ctx,
		postgres.SelectDocumentsInTimeRangeParams{
			Range:  TimespanToRange(span),
			Type:   docType,
			Labels: labels,
		})
	if err != nil {
		return nil, fmt.Errorf("list documents in db: %w", err)
	}

	items := make([]DocumentItem, len(rows))

	for i := range rows {
		items[i] = DocumentItem{
			UUID:           rows[i].UUID,
			CurrentVersion: rows[i].CurrentVersion,
			Language:       rows[i].Language.String,
		}
	}

	return items, nil
}

// ListDocumentsOfType implements DocStore.
func (s *PGDocStore) ListDocumentsOfType(
	ctx context.Context, docType string, language *string, labels []string,
) ([]DocumentItem, error) {
	rows, err := s.reader.SelectBoundedDocumentsWithType(ctx,
		postgres.SelectBoundedDocumentsWithTypeParams{
			Type:     docType,
			Language: pg.PText(language),
			Labels:   labels,
		})
	if err != nil {
		return nil, fmt.Errorf("list documents in db: %w", err)
	}

	items := make([]DocumentItem, len(rows))

	for i := range rows {
		items[i] = DocumentItem{
			UUID:           rows[i].UUID,
			CurrentVersion: rows[i].CurrentVersion,
			Language:       rows[i].Language.String,
		}
	}

	return items, nil
}

// OnSchemaUpdate notifies the channel ch of all archived status
// updates. Subscription is automatically cancelled once the context is
// cancelled.
//
// Note that we don't provide any delivery guarantees for these events.
// non-blocking send is used on ch, so if it's unbuffered events will be
// discarded if the receiver is busy.
func (s *PGDocStore) OnArchivedUpdate(
	ctx context.Context, ch chan ArchivedEvent,
) {
	go s.archived.ListenAll(ctx, ch)
}

// OnSchemaUpdate notifies the channel ch of all schema updates. Subscription is
// automatically cancelled once the context is cancelled.
//
// Note that we don't provide any delivery guarantees for these events.
// non-blocking send is used on ch, so if it's unbuffered events will be
// discarded if the receiver is busy.
func (s *PGDocStore) OnSchemaUpdate(
	ctx context.Context, ch chan SchemaEvent,
) {
	go s.schemas.ListenAll(ctx, ch)
}

// OnSchemaUpdate notifies the channel ch of all schema updates. Subscription is
// automatically cancelled once the context is cancelled.
//
// Note that we don't provide any delivery guarantees for these events.
// non-blocking send is used on ch, so if it's unbuffered events will be
// discarded if the receiver is busy.
func (s *PGDocStore) OnDeprecationUpdate(
	ctx context.Context, ch chan DeprecationEvent,
) {
	go s.deprecations.ListenAll(ctx, ch)
}

// OnWorkflowUpdate notifies the channel ch of all workflow updates.
// Subscription is automatically cancelled once the context is cancelled.
//
// Note that we don't provide any delivery guarantees for these events.
// non-blocking send is used on ch, so if it's unbuffered events will be
// discarded if the receiver is busy.
func (s *PGDocStore) OnWorkflowUpdate(
	ctx context.Context, ch chan WorkflowEvent,
) {
	go s.workflows.ListenAll(ctx, ch)
}

// OnEventOutbox notifies the channel ch of all new outbox events. Subscription
// is automatically cancelled once the context is cancelled.
//
// Note that we don't provide any delivery guarantees for these events.
// non-blocking send is used on ch, so if it's unbuffered events will be
// discarded if the receiver is busy.
func (s *PGDocStore) OnEventOutbox(
	ctx context.Context, ch chan int64,
) {
	go s.eventOutbox.ListenAll(ctx, ch)
}

// OnTypeConfigured notifies the channel ch of all document type configuration
// changes.
//
// Note that we don't provide any delivery guarantees for these events.
// non-blocking send is used on ch, so if it's unbuffered events will be
// discarded if the receiver is busy.
func (s *PGDocStore) OnTypeConfigured(
	ctx context.Context, ch chan TypeConfiguredEvent,
) {
	go s.typeConf.ListenAll(ctx, ch)
}

// OnEventlog notifies the channel ch of all new eventlog IDs. Subscription is
// automatically cancelled once the context is cancelled.
//
// Note that we don't provide any delivery guarantees for these events.
// non-blocking send is used on ch, so if it's unbuffered events will be
// discarded if the receiver is busy.
func (s *PGDocStore) OnEventlog(
	ctx context.Context, ch chan int64,
) {
	go s.eventlog.ListenAll(ctx, ch)
}

// RunListener opens a connection to the database and subscribes to all store
// notifications. The pool must be a direct connection to PostgreSQL, as
// LISTEN/NOTIFY is not supported through PgBouncer.
//
// It blocks until the context is cancelled or the subscriber fails. The
// subscriber reconnects by itself when its own pings stop arriving, but
// returns on any other connection error, such as a database failover
// resetting the LISTEN connection, so the caller is expected to run it under
// a restart loop: nothing on the notification-driven paths polls as a
// fallback, and an eventlog long-poll only returns on its wait timeout for
// as long as the listener is down.
func (s *PGDocStore) RunListener(ctx context.Context, pool *pgxpool.Pool) error {
	sub := pg.NewSubscriber(s.logger, pool, []pg.ChannelSubscription{
		s.archived,
		s.schemas,
		s.deprecations,
		s.workflows,
		s.eventOutbox,
		s.eventlog,
		s.typeConf,
	})

	err := sub.Run(ctx)
	if err != nil {
		return fmt.Errorf("run notification subscriber: %w", err)
	}

	return nil
}

// Delete implements DocStore.
func (s *PGDocStore) Delete(
	ctx context.Context, req DeleteRequest,
) (outErr error) {
	var metaJSON []byte

	if len(req.Meta) > 0 {
		mj, err := json.Marshal(req.Meta)
		if err != nil {
			return fmt.Errorf(
				"failed to marshal metadata for storage: %w", err)
		}

		metaJSON = mj
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	// We defer a rollback, rollback after commit won't be treated as an
	// error.
	defer pg.Rollback(tx, &outErr)

	q := postgres.New(tx)

	mainInfo, err := s.UpdatePreflight(ctx, q, req.UUID, req.IfMatch, nil)
	if err != nil {
		return err
	}

	if !mainInfo.Exists {
		return nil
	}

	lock := checkLock(mainInfo.Lock, req.LockToken, lockOps{document: true})
	if lock == lockCheckDenied {
		return lockDeniedError(mainInfo.Lock)
	}

	var (
		metaUUID uuid.UUID
		metaInfo *UpdatePrefligthInfo
	)

	deleteDocs := []uuid.UUID{req.UUID}

	if mainInfo.MainDoc == nil {
		metaUUID, _ = metaIdentity(req.UUID)

		// Make a preflight request for the meta document.
		mInfo, err := s.UpdatePreflight(ctx, q, metaUUID, 0, mainInfo.MainDoc)
		if err != nil {
			return fmt.Errorf("meta document: %w", err)
		}

		if mInfo.Exists {
			metaInfo = mInfo

			deleteDocs = append(deleteDocs, metaUUID)
		}
	}

	timeout := time.After(s.opts.DeleteTimeout)

	archived := make(chan ArchivedEvent, 1)

	go s.archived.Listen(ctx, archived, func(e ArchivedEvent) bool {
		return slices.Contains(deleteDocs, e.UUID)
	})

	for {
		var remaining int32

		for _, id := range deleteDocs {
			n, err := q.GetDocumentUnarchivedCount(ctx, id)
			if err != nil {
				return fmt.Errorf(
					"failed to check archiving status for %s: %w",
					id, err)
			}

			remaining += n
		}

		if remaining == 0 {
			break
		}

		select {
		case <-timeout:
			return StoreErrorf(ErrCodeFailedPrecondition,
				"timed out while waiting for archiving to complete")
		case <-time.After(1 * time.Second):
		case <-archived:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	var metaDocRecord int64

	if metaInfo != nil {
		mdr, err := s.insertDeleteRecord(
			ctx, tx, req.Updated, req.Updater,
			metaUUID, metaInfo,
			metaJSON, 0, nil, nil,
		)
		if err != nil {
			return fmt.Errorf(
				"create meta doc delete record: %w", err)
		}

		metaDocRecord = mdr
	}

	acl, err := s.GetDocumentACL(ctx, req.UUID)
	if err != nil {
		return fmt.Errorf("get ACLs for archiving: %w", err)
	}

	attachments, err := q.GetDocumentAttachmentDetails(ctx, req.UUID)
	if err != nil {
		return fmt.Errorf("get attachment info for archiving: %w", err)
	}

	_, err = s.insertDeleteRecord(
		ctx, tx, req.Updated, req.Updater,
		req.UUID, mainInfo,
		metaJSON, metaDocRecord, acl, attachments,
	)
	if err != nil {
		return fmt.Errorf(
			"create delete record: %w", err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("commit delete: %w", err)
	}

	return nil
}

func (s *PGDocStore) insertDeleteRecord(
	ctx context.Context, tx pgx.Tx,
	updated time.Time, updater string,
	id uuid.UUID,
	pf *UpdatePrefligthInfo,
	metaJSON []byte,
	metaDocRecord int64,
	acls []ACLEntry,
	attachments []postgres.AttachedObject,
) (int64, error) {
	q := postgres.New(tx)

	heads, err := q.GetDocumentHeads(ctx, id)
	if err != nil {
		return 0, fmt.Errorf("get document heads: %w", err)
	}

	statusHeads := make(map[string]int64, len(heads))

	for _, h := range heads {
		statusHeads[h.Name] = h.CurrentID
	}

	aclEntries := make([]postgres.ACLEntry, len(acls))

	for i := range acls {
		aclEntries[i] = postgres.ACLEntry{
			URI:         acls[i].URI,
			Permissions: acls[i].Permissions,
		}
	}

	recordID, err := q.InsertDeleteRecord(ctx,
		postgres.InsertDeleteRecordParams{
			UUID:          id,
			Nonce:         pf.Info.Nonce,
			URI:           pf.Info.URI,
			Type:          pf.Info.Type,
			Version:       pf.Info.CurrentVersion,
			Created:       pg.Time(updated),
			CreatorUri:    updater,
			Meta:          metaJSON,
			MainDoc:       pg.PUUID(pf.MainDoc),
			MainDocType:   pg.TextOrNull(pf.MainDocType),
			MetaDocRecord: pg.BigintOrNull(metaDocRecord),
			Language:      pg.Text(pf.Language),
			Heads:         statusHeads,
			Acl:           aclEntries,
			Attachments:   attachments,
		})
	if err != nil {
		return 0, fmt.Errorf("create delete record: %w", err)
	}

	err = addEventToOutbox(ctx, tx, postgres.OutboxEvent{
		Event:            string(TypeDeleteDocument),
		UUID:             id,
		Nonce:            pf.Info.Nonce,
		Version:          pf.Info.CurrentVersion,
		Timestamp:        updated,
		Updater:          updater,
		Type:             pf.Info.Type,
		MainDocument:     pf.MainDoc,
		MainDocumentType: pf.MainDocType,
		Language:         pf.Language,
		DeleteRecordID:   recordID,
	})
	if err != nil {
		return 0, fmt.Errorf("add delete event to outbox: %w", err)
	}

	err = q.DeleteDocumentEntry(ctx, id)
	if err != nil {
		return 0, fmt.Errorf(
			"delete current document entry: %w", err)
	}

	err = q.InsertDeletionPlaceholder(ctx,
		postgres.InsertDeletionPlaceholderParams{
			UUID:     id,
			URI:      pf.Info.URI,
			RecordID: recordID,
			Nonce:    pf.Info.Nonce,
		})
	if err != nil {
		return 0, fmt.Errorf(
			"insert deletion placeholder: %w", err)
	}

	return recordID, nil
}

// newGenerationNonce mints the nonce for a new document generation. UUIDv7 is
// used so that the generations of a document sort in creation order, but that
// only holds for generations created after this was introduced: nonces minted
// before it are random v4 and keep those values for ever.
func newGenerationNonce() (uuid.UUID, error) {
	nonce, err := uuid.NewV7()
	if err != nil {
		return uuid.UUID{}, fmt.Errorf("generate nonce: %w", err)
	}

	return nonce, nil
}

func (s *PGDocStore) RestoreDocument(
	ctx context.Context, docUUID uuid.UUID, deleteRecordID int64,
	creator string, acl []ACLEntry,
) (outErr error) {
	specData, err := json.Marshal(RestoreSpec{
		ACL: acl,
	})
	if err != nil {
		return fmt.Errorf("marshal restore spec: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	// We defer a rollback, rollback after commit won't be treated as an
	// error.
	defer pg.Rollback(tx, &outErr)

	q := postgres.New(tx)

	record, err := q.GetDeleteRecordForUpdate(ctx,
		postgres.GetDeleteRecordForUpdateParams{
			ID:   deleteRecordID,
			UUID: docUUID,
		})
	if errors.Is(err, pgx.ErrNoRows) {
		return StoreErrorf(ErrCodeNotFound,
			"delete record doesn't exist")
	} else if err != nil {
		return fmt.Errorf("read delete record: %w", err)
	}

	if record.Purged.Valid {
		return StoreErrorf(ErrCodeBadRequest,
			"delete record has been purged")
	}

	pendingPurge, err := q.CheckForPendingPurge(ctx, deleteRecordID)
	if err != nil {
		return fmt.Errorf("check for pending purges: %w", err)
	}

	if pendingPurge {
		return StoreErrorf(ErrCodeBadRequest,
			"delete record has been queued for purging")
	}

	state, err := q.ReadForRestore(ctx, docUUID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("check document status: %w", err)
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		if !state.Valid {
			return StoreErrorf(ErrCodeExists,
				"document already exists")
		}

		return StoreErrorf(ErrCodeFailedPrecondition,
			"document is currently locked for %q", state.String)
	}

	nonce, err := newGenerationNonce()
	if err != nil {
		return err
	}

	// Insert a placeholder document row vith the state restoring and
	// version 0.
	err = q.InsertDocument(ctx, postgres.InsertDocumentParams{
		UUID:        docUUID,
		Nonce:       nonce,
		URI:         record.URI,
		Type:        record.Type,
		Created:     pg.Time(time.Now()),
		CreatorUri:  creator,
		Version:     0,
		Language:    record.Language,
		SystemState: pg.Text(SystemStateRestoring),
		RestoredFromRecord: pgtype.Int8{
			Int64: deleteRecordID,
			Valid: true,
		},
		RestoredFromNonce: pgtype.UUID{
			Bytes: record.Nonce,
			Valid: true,
		},
	})
	if pg.IsConstraintError(err, "document_pkey") {
		return StoreErrorf(ErrCodeFailedPrecondition,
			"document already exists")
	} else if err != nil {
		return fmt.Errorf("insert restore placeholder: %w", err)
	}

	err = q.InsertRestoreRequest(ctx,
		postgres.InsertRestoreRequestParams{
			UUID:           docUUID,
			DeleteRecordID: deleteRecordID,
			Created:        pg.Time(time.Now()),
			Creator:        creator,
			Spec:           specData,
		})
	if err != nil {
		return fmt.Errorf("insert restore request: %w", err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("commit restore: %w", err)
	}

	return nil
}

func (s *PGDocStore) PurgeDocument(
	ctx context.Context, docUUID uuid.UUID, deleteRecordID int64,
	creator string,
) (outErr error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	// We defer a rollback, rollback after commit won't be treated as an
	// error.
	defer pg.Rollback(tx, &outErr)

	q := postgres.New(tx)

	record, err := q.GetDeleteRecordForUpdate(ctx,
		postgres.GetDeleteRecordForUpdateParams{
			ID:   deleteRecordID,
			UUID: docUUID,
		})
	if errors.Is(err, pgx.ErrNoRows) {
		return StoreErrorf(ErrCodeNotFound,
			"delete record doesn't exist")
	} else if err != nil {
		return fmt.Errorf("read delete record: %w", err)
	}

	if record.Purged.Valid {
		// Treat this as ok, the end goal has been achieved after all.
		return nil
	}

	pendingPurge, err := q.CheckForPendingPurge(ctx, deleteRecordID)
	if err != nil {
		return fmt.Errorf("check for pending purges: %w", err)
	}

	if pendingPurge {
		// Likewise ok.
		return nil
	}

	err = q.InsertPurgeRequest(ctx, postgres.InsertPurgeRequestParams{
		UUID:           docUUID,
		DeleteRecordID: deleteRecordID,
		Created:        pg.Time(time.Now()),
		Creator:        creator,
	})
	if err != nil {
		return fmt.Errorf("insert purge request: %w", err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("commit restore: %w", err)
	}

	return nil
}

func (s *PGDocStore) ListDeleteRecords(
	ctx context.Context, docUUID *uuid.UUID,
	beforeID int64, beforeTime *time.Time,
) ([]DeleteRecord, error) {
	// Before time will be ignored when beforeID pagination is used.
	if beforeID != 0 {
		beforeTime = nil
	}

	rows, err := s.reader.ListDeleteRecords(ctx,
		postgres.ListDeleteRecordsParams{
			UUID:       pg.PUUID(docUUID),
			BeforeID:   beforeID,
			BeforeTime: pg.PTime(beforeTime),
		})
	if err != nil {
		return nil, fmt.Errorf("read rows from database: %w", err)
	}

	res := make([]DeleteRecord, len(rows))

	for i, row := range rows {
		meta := make(newsdoc.DataMap)

		if row.Meta != nil {
			err := json.Unmarshal(row.Meta, &meta)
			if err != nil {
				return nil, fmt.Errorf(
					"unmarshal meta of delete record %d: %w",
					row.ID, err)
			}
		}

		var (
			mainDoc   *uuid.UUID
			finalised *time.Time
			purged    *time.Time
		)

		if row.MainDoc.Valid {
			var id uuid.UUID = row.MainDoc.Bytes

			mainDoc = &id
		}

		if row.Finalised.Valid {
			finalised = &row.Finalised.Time
		}

		if row.Purged.Valid {
			purged = &row.Purged.Time
		}

		res[i] = DeleteRecord{
			ID:           row.ID,
			UUID:         row.UUID,
			URI:          row.URI,
			Type:         row.Type,
			Language:     row.Language.String,
			Version:      row.Version,
			Created:      row.Created.Time,
			Creator:      row.CreatorUri,
			Meta:         meta,
			MainDocument: mainDoc,
			Finalised:    finalised,
			Purged:       purged,
		}
	}

	return res, nil
}

// GetDocument implements DocStore.
func (s *PGDocStore) GetDocument(
	ctx context.Context, uuid uuid.UUID, version int64,
) (*newsdoc.Document, int64, error) {
	var (
		err  error
		data []byte
	)

	if version == 0 {
		res, e := s.reader.GetDocumentData(ctx, uuid)
		if e == nil {
			data = res.DocumentData
			version = res.Version
		}

		err = e
	} else {
		data, err = s.reader.GetDocumentVersionData(ctx,
			postgres.GetDocumentVersionDataParams{
				UUID:    uuid,
				Version: version,
			})
	}

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, StoreErrorf(ErrCodeNotFound, "not found")
	} else if err != nil {
		return nil, 0, fmt.Errorf("failed to fetch document data: %w", err)
	}

	// TODO: check for nil data after pruning has been implemented.

	var d newsdoc.Document

	err = json.Unmarshal(data, &d)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"got an unreadable document from the database: %w", err)
	}

	return &d, version, nil
}

type BulkGetReference struct {
	UUID    uuid.UUID
	Version int64
}

type BulkGetItem struct {
	UUID     uuid.UUID
	Document newsdoc.Document
	Version  int64
	// Size is the size of the document data as loaded from the database,
	// in bytes.
	Size int
}

// BulkGetDocuments implements DocStore.
func (s *PGDocStore) BulkGetDocuments(
	ctx context.Context, documents []BulkGetReference,
) ([]BulkGetItem, error) {
	ids := make([]uuid.UUID, len(documents))
	versions := make([]int64, len(documents))

	for i, ref := range documents {
		ids[i] = ref.UUID
		versions[i] = ref.Version
	}

	docs, err := s.reader.BulkGetDocumentData(ctx,
		postgres.BulkGetDocumentDataParams{
			Uuids:    ids,
			Versions: versions,
		})
	if err != nil {
		return nil, fmt.Errorf("load documents from database: %w", err)
	}

	result := make([]BulkGetItem, 0, len(docs))

	for _, row := range docs {
		var d newsdoc.Document

		// TODO: check for nil data after pruning has been implemented.

		err = json.Unmarshal(row.DocumentData, &d)
		if err != nil {
			return nil, fmt.Errorf(
				"got an unreadable document from the database for %q v%d: %w",
				row.UUID, row.Version, err)
		}

		result = append(result, BulkGetItem{
			UUID:     row.UUID,
			Document: d,
			Version:  row.Version,
			Size:     len(row.DocumentData),
		})
	}

	return result, nil
}

// VersionSearchInfo is the timespans and labels of a document version.
type VersionSearchInfo struct {
	UUID      uuid.UUID
	Version   int64
	Timespans []Timespan
	Labels    []string
}

// BulkGetVersionSearchInfo implements DocStore.
func (s *PGDocStore) BulkGetVersionSearchInfo(
	ctx context.Context, refs []BulkGetReference,
) ([]VersionSearchInfo, error) {
	ids := make([]uuid.UUID, len(refs))
	versions := make([]int64, len(refs))

	for i, ref := range refs {
		ids[i] = ref.UUID
		versions[i] = ref.Version
	}

	rows, err := s.reader.BulkGetDocumentVersionSearchInfo(ctx,
		postgres.BulkGetDocumentVersionSearchInfoParams{
			Uuids:    ids,
			Versions: versions,
		})
	if err != nil {
		return nil, fmt.Errorf("load version search info: %w", err)
	}

	res := make([]VersionSearchInfo, len(rows))

	for i, r := range rows {
		res[i] = VersionSearchInfo{
			UUID:    r.UUID,
			Version: r.Version,
			Timespans: NormaliseTimespans(
				TimestampRangesToTimespans(r.Time), time.UTC),
			Labels: r.Labels,
		}
	}

	return res, nil
}

// DocumentListSelector selects the documents to list. Status and Checkpoint
// are mutually exclusive.
type DocumentListSelector struct {
	Type       string
	Status     string
	Checkpoint string
	// Labels that the documents must all carry. For a status selector
	// they are the labels of the version the head points at.
	Labels []string
}

type ListDocumentsQuery struct {
	Selector DocumentListSelector
	// Current returns the current version of each document rather than
	// the version the selected status head points at.
	Current bool
	// From is the inclusive lower bound for the document UUIDs to list.
	From  uuid.UUID
	Limit int64
}

type ListedDocument struct {
	UUID    uuid.UUID
	Version int64
}

// ListDocuments implements DocStore.
func (s *PGDocStore) ListDocuments(
	ctx context.Context, q ListDocumentsQuery,
) ([]ListedDocument, error) {
	sel := q.Selector

	switch {
	case sel.Status != "":
		rows, err := s.reader.ListDocumentsByStatus(ctx,
			postgres.ListDocumentsByStatusParams{
				Type:     sel.Type,
				Status:   sel.Status,
				FromUuid: q.From,
				Labels:   sel.Labels,
				RowLimit: q.Limit,
			})
		if err != nil {
			return nil, fmt.Errorf("list documents by status: %w", err)
		}

		res := make([]ListedDocument, len(rows))

		for i, r := range rows {
			res[i] = ListedDocument{
				UUID:    r.UUID,
				Version: r.StatusVersion,
			}

			if q.Current {
				res[i].Version = r.CurrentVersion
			}
		}

		return res, nil
	case sel.Checkpoint != "":
		rows, err := s.reader.ListDocumentsByCheckpoint(ctx,
			postgres.ListDocumentsByCheckpointParams{
				Type:        sel.Type,
				Checkpoint:  sel.Checkpoint,
				FromUuid:    q.From,
				RequireHead: !q.Current,
				RowLimit:    q.Limit,
			})
		if err != nil {
			return nil, fmt.Errorf(
				"list documents by checkpoint: %w", err)
		}

		res := make([]ListedDocument, len(rows))

		for i, r := range rows {
			res[i] = ListedDocument{
				UUID:    r.UUID,
				Version: r.StatusVersion,
			}

			if q.Current {
				res[i].Version = r.CurrentVersion
			}
		}

		return res, nil
	default:
		rows, err := s.reader.ListDocumentsByType(ctx,
			postgres.ListDocumentsByTypeParams{
				Type:     sel.Type,
				FromUuid: q.From,
				Labels:   sel.Labels,
				RowLimit: q.Limit,
			})
		if err != nil {
			return nil, fmt.Errorf("list documents by type: %w", err)
		}

		res := make([]ListedDocument, len(rows))

		for i, r := range rows {
			res[i] = ListedDocument{
				UUID:    r.UUID,
				Version: r.CurrentVersion,
			}
		}

		return res, nil
	}
}

func (s *PGDocStore) GetLastEvent(
	ctx context.Context,
) (*Event, error) {
	res, err := s.reader.GetLastEvent(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, StoreErrorf(ErrCodeNotFound, "not found")
	} else if err != nil {
		return nil, fmt.Errorf("database query failed: %w", err)
	}

	return &Event{
		ID:               res.ID,
		Event:            EventType(res.Event),
		UUID:             res.UUID,
		Timestamp:        res.Timestamp.Time,
		Updater:          res.Updater.String,
		Type:             res.Type.String,
		Version:          res.Version.Int64,
		Status:           res.Status.String,
		StatusID:         res.StatusID.Int64,
		MainDocument:     pg.ToUUIDPointer(res.MainDoc),
		MainDocumentType: res.MainDocType.String,
		Language:         res.Language.String,
		OldLanguage:      res.OldLanguage.String,
	}, nil
}

// GetLastEventID implements DocStore.
func (s *PGDocStore) GetLastEventID(ctx context.Context) (int64, error) {
	id, err := s.reader.GetLastEventID(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, StoreErrorf(ErrCodeNotFound, "not found")
	} else if err != nil {
		return 0, fmt.Errorf("database query failed: %w", err)
	}

	return id, nil
}

func (s *PGDocStore) GetEventlog(
	ctx context.Context, after int64, limit int32,
) ([]Event, error) {
	res, err := s.reader.GetEventlog(ctx, postgres.GetEventlogParams{
		After:    after,
		RowLimit: limit,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read from database: %w", err)
	}

	evts := make([]Event, len(res))

	for i := range res {
		e, err := eventlogRowToEvent(res[i])
		if err != nil {
			return nil, fmt.Errorf("read event %d: %w", res[i].ID, err)
		}

		evts[i] = e
	}

	return evts, nil
}

func eventlogRowToEvent(r postgres.GetEventlogRow) (Event, error) {
	e := Event{
		ID:                 r.ID,
		Event:              EventType(r.Event),
		UUID:               r.UUID,
		Nonce:              r.Nonce,
		Timestamp:          r.Timestamp.Time,
		Updater:            r.Updater.String,
		Type:               r.Type.String,
		Version:            r.Version.Int64,
		Status:             r.Status.String,
		StatusID:           r.StatusID.Int64,
		MainDocument:       pg.ToUUIDPointer(r.MainDoc),
		MainDocumentType:   r.MainDocType.String,
		Language:           r.Language.String,
		OldLanguage:        r.OldLanguage.String,
		SystemState:        r.SystemState.String,
		WorkflowStep:       r.WorkflowState.String,
		WorkflowCheckpoint: r.WorkflowCheckpoint.String,
	}

	extra := r.Extra
	if extra != nil {
		e.Timespans = extra.Timespans
		e.Labels = extra.Labels
		e.AttachedObjects = extra.AttachedObjects
		e.DetachedObjects = extra.DetachedObjects
		e.DeleteRecordID = extra.DeleteRecordID
		e.SchemaGeneration = extra.SchemaGeneration
		e.RestoredFromRecord = extra.RestoredFromRecord
		e.RestoredFromNonce = extra.RestoredFromNonce
	}

	if r.Acl != nil {
		err := json.Unmarshal(r.Acl, &e.ACL)
		if err != nil {
			return Event{}, fmt.Errorf(
				"failed to unmarshal event ACL: %w", err)
		}
	}

	return e, nil
}

func (s *PGDocStore) GetCompactedEventlog(
	ctx context.Context, req GetCompactedEventlogRequest,
) ([]Event, error) {
	params := postgres.GetCompactedEventlogParams{
		After:     req.After,
		Until:     req.Until,
		Type:      pg.TextOrNull(req.Type),
		RowOffset: req.Offset,
	}

	if req.Limit != nil {
		params.RowLimit = pgtype.Int4{
			Int32: *req.Limit,
			Valid: true,
		}
	}

	res, err := s.reader.GetCompactedEventlog(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("failed to read from database: %w", err)
	}

	evts := make([]Event, len(res))

	for i := range res {
		e := Event{
			ID:                 res[i].ID,
			Event:              EventType(res[i].Event),
			UUID:               res[i].UUID,
			Nonce:              res[i].Nonce,
			Timestamp:          res[i].Timestamp.Time,
			Updater:            res[i].Updater.String,
			Type:               res[i].Type.String,
			Version:            res[i].Version.Int64,
			Status:             res[i].Status.String,
			StatusID:           res[i].StatusID.Int64,
			MainDocument:       pg.ToUUIDPointer(res[i].MainDoc),
			MainDocumentType:   res[i].MainDocType.String,
			Language:           res[i].Language.String,
			OldLanguage:        res[i].OldLanguage.String,
			SystemState:        res[i].SystemState.String,
			WorkflowStep:       res[i].WorkflowState.String,
			WorkflowCheckpoint: res[i].WorkflowCheckpoint.String,
		}

		extra := res[i].Extra
		if extra != nil {
			e.AttachedObjects = extra.AttachedObjects
			e.DetachedObjects = extra.DetachedObjects
			e.DeleteRecordID = extra.DeleteRecordID
			e.Timespans = extra.Timespans
			e.Labels = extra.Labels
			e.RestoredFromRecord = extra.RestoredFromRecord
			e.RestoredFromNonce = extra.RestoredFromNonce
		}

		if res[i].Acl != nil {
			err := json.Unmarshal(res[i].Acl, &e.ACL)
			if err != nil {
				return nil, fmt.Errorf(
					"failed to unmarshal event ACL: %w", err)
			}
		}

		evts[i] = e
	}

	return evts, nil
}

func (s *PGDocStore) GetSinkPosition(ctx context.Context, name string) (int64, error) {
	pos, err := s.reader.GetEventsinkPosition(ctx, name)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	} else if err != nil {
		return 0, fmt.Errorf("failed to read database record: %w", err)
	}

	return pos, nil
}

func (s *PGDocStore) SetSinkPosition(ctx context.Context, name string, pos int64) error {
	err := s.reader.UpdateEventsinkPosition(ctx, postgres.UpdateEventsinkPositionParams{
		Name:     name,
		Position: pos,
	})
	if err != nil {
		return fmt.Errorf("failed update database record: %w", err)
	}

	return nil
}

func (s *PGDocStore) GetVersion(
	ctx context.Context, uuid uuid.UUID, version int64,
) (DocumentUpdate, error) {
	v, err := s.reader.GetVersion(ctx, postgres.GetVersionParams{
		UUID:    uuid,
		Version: version,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return DocumentUpdate{}, StoreErrorf(
			ErrCodeNotFound, "not found")
	} else if err != nil {
		return DocumentUpdate{}, fmt.Errorf(
			"failed to fetch version info: %w", err)
	}

	up := DocumentUpdate{
		Version: version,
		Creator: v.CreatorUri,
		Created: v.Created.Time,
	}

	if v.Meta != nil {
		err := json.Unmarshal(v.Meta, &up.Meta)
		if err != nil {
			return DocumentUpdate{}, fmt.Errorf(
				"failed to unmarshal metadata for version %d: %w",
				version, err)
		}
	}

	return up, nil
}

func (s *PGDocStore) GetVersionHistory(
	ctx context.Context, uuid uuid.UUID,
	before int64, count int64, loadStatuses bool,
) ([]DocumentHistoryItem, error) {
	if count > VersionHistoryMaxCount {
		return nil, fmt.Errorf("count cannot be greater than %d",
			VersionHistoryMaxCount)
	}

	history, err := s.reader.GetVersions(ctx, postgres.GetVersionsParams{
		UUID:   uuid,
		Before: before,
		Count:  count,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch version history: %w", err)
	}

	versions := make([]int64, len(history))
	updates := make([]DocumentHistoryItem, len(history))

	for i, v := range history {
		up := DocumentHistoryItem{
			Version:  v.Version,
			Creator:  v.CreatorUri,
			Created:  v.Created.Time,
			Statuses: make(map[string][]Status),
		}

		if v.Meta != nil {
			err := json.Unmarshal(v.Meta, &up.Meta)
			if err != nil {
				return nil, fmt.Errorf(
					"unmarshal metadata for version %d: %w",
					v.Version, err)
			}
		}

		updates[i] = up
		versions[i] = v.Version
	}

	// Bail early if we aren't loading statuses or no versions were found.
	if !loadStatuses || len(versions) == 0 {
		return updates, nil
	}

	statuses, err := s.reader.GetStatusesForVersions(ctx,
		postgres.GetStatusesForVersionsParams{
			UUID:     uuid,
			Versions: versions,
		})
	if err != nil {
		return nil, fmt.Errorf("load statuses: %w", err)
	}

	var versionIdx int

	for _, status := range statuses {
		// Find the version that the status applies to.
		for versions[versionIdx] != status.Version {
			versionIdx++

			if versionIdx > len(versions) {
				versionIdx = -1

				break
			}
		}

		if versionIdx == -1 {
			break
		}

		updates[versionIdx].Statuses[status.Name] = append(
			updates[versionIdx].Statuses[status.Name],
			Status{
				ID:             status.ID,
				Version:        status.Version,
				Creator:        status.CreatorUri,
				Created:        status.Created.Time,
				Meta:           status.Meta,
				MetaDocVersion: status.MetaDocVersion.Int64,
			},
		)
	}

	return updates, nil
}

func (s *PGDocStore) GetNilStatuses(
	ctx context.Context, uuid uuid.UUID,
	names []string,
) (map[string][]Status, error) {
	if len(names) == 0 {
		names = nil
	}

	res, err := s.reader.GetNilStatuses(ctx, postgres.GetNilStatusesParams{
		UUID:  uuid,
		Names: names,
	})
	if err != nil {
		return nil, fmt.Errorf("read from database: %w", err)
	}

	m := make(map[string][]Status, len(res))

	for _, row := range res {
		m[row.Name] = append(m[row.Name], Status{
			ID:             row.ID,
			Version:        row.Version,
			Creator:        row.CreatorUri,
			Created:        row.Created.Time,
			Meta:           row.Meta,
			MetaDocVersion: row.MetaDocVersion.Int64,
		})
	}

	return m, nil
}

func (s *PGDocStore) GetStatus(
	ctx context.Context, uuid uuid.UUID,
	name string, id int64,
) (Status, error) {
	row, err := s.reader.GetStatus(ctx, postgres.GetStatusParams{
		UUID: uuid,
		Name: name,
		ID:   id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Status{}, StoreErrorf(ErrCodeNotFound, "no status found")
	} else if err != nil {
		return Status{}, fmt.Errorf("database error: %w", err)
	}

	return Status{
		ID:             row.ID,
		Version:        row.Version,
		Creator:        row.CreatorUri,
		Created:        row.Created.Time,
		Meta:           row.Meta,
		MetaDocVersion: row.MetaDocVersion.Int64,
	}, nil
}

func (s *PGDocStore) GetStatusHistory(
	ctx context.Context, uuid uuid.UUID,
	name string, before int64, count int,
) ([]Status, error) {
	if count > StatusHistoryMaxCount {
		return nil, fmt.Errorf("count cannot be greater than %d",
			StatusHistoryMaxCount)
	}

	history, err := s.reader.GetStatusVersions(ctx, postgres.GetStatusVersionsParams{
		UUID:   uuid,
		Name:   name,
		Before: before,
		Count:  internal.MustInt32(count),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch status history: %w", err)
	}

	statuses := make([]Status, len(history))

	for i := range history {
		s := Status{
			ID:             history[i].ID,
			Version:        history[i].Version,
			Creator:        history[i].CreatorUri,
			Created:        history[i].Created.Time,
			MetaDocVersion: history[i].MetaDocVersion.Int64,
			Meta:           history[i].Meta,
		}

		statuses[i] = s
	}

	return statuses, nil
}

// BulkCheckPermissions implements DocStore.
func (s *PGDocStore) BulkCheckPermissions(
	ctx context.Context, req BulkCheckPermissionRequest,
) ([]uuid.UUID, error) {
	perms := make([]string, len(req.Permissions))

	for i := range req.Permissions {
		perms[i] = string(req.Permissions[i])
	}

	uuids, err := s.reader.BulkCheckPermissions(ctx, postgres.BulkCheckPermissionsParams{
		URI:         req.GranteeURIs,
		Permissions: perms,
		Uuids:       req.UUIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("check acls: %w", err)
	}

	return uuids, nil
}

// GetStatusOverview implements DocStore.
func (s *PGDocStore) GetStatusOverview(
	ctx context.Context, uuids []uuid.UUID, statuses []string,
	getMeta bool,
) ([]StatusOverviewItem, error) {
	versions, err := s.reader.GetCurrentDocumentVersions(ctx, uuids)
	if err != nil {
		return nil, fmt.Errorf("get current versions: %w", err)
	}

	collected := make(map[uuid.UUID]*StatusOverviewItem, len(versions))

	for _, v := range versions {
		collected[v.UUID] = &StatusOverviewItem{
			UUID:               v.UUID,
			CreatorURI:         v.CreatorUri,
			UpdaterURI:         v.UpdaterUri,
			CurrentVersion:     v.CurrentVersion,
			Updated:            v.Updated.Time,
			WorkflowStep:       v.WorkflowStep.String,
			WorkflowCheckpoint: v.WorkflowCheckpoint.String,
		}
	}

	if len(statuses) > 0 {
		heads, err := s.reader.GetMultipleStatusHeads(ctx,
			postgres.GetMultipleStatusHeadsParams{
				Uuids:    uuids,
				Statuses: statuses,
				GetMeta:  getMeta,
			})
		if err != nil {
			return nil, fmt.Errorf("get document heads: %w", err)
		}

		for _, h := range heads {
			doc := collected[h.UUID]
			if doc.Heads == nil {
				doc.Heads = make(map[string]Status)
			}

			var meta newsdoc.DataMap

			if len(h.Meta) != 0 {
				err := json.Unmarshal(h.Meta, &meta)
				if err != nil {
					return nil, fmt.Errorf(
						"unmarshal metadata for %s status %q: %w",
						h.UUID, h.Name, err)
				}
			}

			doc.Heads[h.Name] = Status{
				ID:             h.CurrentID,
				Version:        h.Version,
				Creator:        h.UpdaterUri,
				Created:        h.Updated.Time,
				Meta:           meta,
				MetaDocVersion: h.MetaDocVersion.Int64,
			}
		}
	}

	var res []StatusOverviewItem

	for _, id := range uuids {
		item, ok := collected[id]
		if !ok {
			continue
		}

		res = append(res, *item)
	}

	return res, nil
}

// GetDocumentMeta implements DocStore.
func (s *PGDocStore) GetDocumentMeta(
	ctx context.Context, docID uuid.UUID,
) (*DocumentMeta, error) {
	info, err := s.reader.GetDocumentInfo(ctx, postgres.GetDocumentInfoParams{
		UUID: docID,
		Now:  pg.Time(time.Now()),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, StoreErrorf(ErrCodeNotFound, "not found")
	} else if err != nil {
		return nil, fmt.Errorf("failed to fetch document info: %w", err)
	}

	if info.SystemState.Valid {
		state := SystemState(info.SystemState.String)

		switch state {
		case SystemStateDeleting, SystemStateRestoring:
			return &DocumentMeta{
				SystemLock: state,
			}, nil
		default:
			return nil, fmt.Errorf(
				"unknown system state for document: %q",
				state,
			)
		}
	}

	var mainDoc string

	if info.MainDoc.Valid {
		mainDoc = uuid.UUID(info.MainDoc.Bytes).String()
	}

	meta := DocumentMeta{
		Type:               info.Type,
		Nonce:              info.Nonce,
		Created:            info.Created.Time,
		CreatorURI:         info.CreatorUri,
		Modified:           info.Updated.Time,
		UpdaterURI:         info.UpdaterUri,
		CurrentVersion:     info.CurrentVersion,
		Statuses:           make(map[string]StatusHead),
		MainDocument:       mainDoc,
		WorkflowState:      info.WorkflowState.String,
		WorkflowCheckpoint: info.WorkflowCheckpoint.String,
		RestoredFromRecord: info.RestoredFromRecord.Int64,
		RestoredFromNonce:  pg.ToUUIDPointer(info.RestoredFromNonce),
		Lock: Lock{
			Token:       info.LockToken.String,
			URI:         info.LockUri.String,
			Created:     info.LockCreated.Time,
			Expires:     info.LockExpires.Time,
			App:         info.LockApp.String,
			Comment:     info.LockComment.String,
			Exclusivity: LockExclusivity(info.LockExclusivity.String),
		},
	}

	heads, err := s.getFullDocumentHeads(ctx, s.reader, docID)
	if err != nil {
		return nil, err
	}

	meta.Statuses = heads

	attached, err := s.reader.GetAttachments(ctx, docID)
	if err != nil {
		return nil, fmt.Errorf("get attachment information: %w", err)
	}

	meta.Attachments = make([]AttachmentRef, len(attached))

	for i := range attached {
		meta.Attachments[i] = AttachmentRef{
			Name:    attached[i].Name,
			Version: attached[i].Version,
		}
	}

	acl, err := s.GetDocumentACL(ctx, docID)
	if err != nil {
		return nil, err
	}

	meta.ACL = acl

	return &meta, nil
}

// GetDocumentMeta implements DocStore.
func (s *PGDocStore) BulkGetDocumentMeta(
	ctx context.Context, documents []uuid.UUID,
) (map[uuid.UUID]*DocumentMeta, error) {
	infoRows, err := s.reader.BulkGetDocumentInfo(ctx, postgres.BulkGetDocumentInfoParams{
		Uuids: documents,
		Now:   pg.Time(time.Now()),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch document info: %w", err)
	}

	result := make(map[uuid.UUID]*DocumentMeta, len(infoRows))
	foundDocs := make([]uuid.UUID, 0, len(infoRows))

	for _, info := range infoRows {
		// If the document is in a system state lock just add that to
		// the result and don't do any further processing.
		if info.SystemState.Valid {
			state := SystemState(info.SystemState.String)

			switch state {
			case SystemStateDeleting, SystemStateRestoring:
				result[info.UUID] = &DocumentMeta{
					SystemLock: state,
				}
			}

			continue
		}

		var mainDoc string

		if info.MainDoc.Valid {
			mainDoc = uuid.UUID(info.MainDoc.Bytes).String()
		}

		meta := DocumentMeta{
			Type:               info.Type,
			Nonce:              info.Nonce,
			Created:            info.Created.Time,
			CreatorURI:         info.CreatorUri,
			Modified:           info.Updated.Time,
			UpdaterURI:         info.UpdaterUri,
			CurrentVersion:     info.CurrentVersion,
			Statuses:           make(map[string]StatusHead),
			MainDocument:       mainDoc,
			WorkflowState:      info.WorkflowState.String,
			WorkflowCheckpoint: info.WorkflowCheckpoint.String,
			RestoredFromRecord: info.RestoredFromRecord.Int64,
			RestoredFromNonce:  pg.ToUUIDPointer(info.RestoredFromNonce),
			Lock: Lock{
				Token:       info.LockToken.String,
				URI:         info.LockUri.String,
				Created:     info.LockCreated.Time,
				Expires:     info.LockExpires.Time,
				App:         info.LockApp.String,
				Comment:     info.LockComment.String,
				Exclusivity: LockExclusivity(info.LockExclusivity.String),
			},
		}

		result[info.UUID] = &meta
		foundDocs = append(foundDocs, info.UUID)
	}

	bulkHeads, err := s.bulkGetFullDocumentHeads(ctx, s.reader, foundDocs)
	if err != nil {
		return nil, err
	}

	for docID, heads := range bulkHeads {
		meta, ok := result[docID]
		if !ok {
			continue
		}

		meta.Statuses = heads
	}

	attached, err := s.reader.BulkGetAttachments(ctx, foundDocs)
	if err != nil {
		return nil, fmt.Errorf("get attachment information: %w", err)
	}

	for _, item := range attached {
		meta, ok := result[item.Document]
		if !ok {
			continue
		}

		meta.Attachments = append(meta.Attachments,
			AttachmentRef{
				Name:    item.Name,
				Version: item.Version,
			})
	}

	bulkACLs, err := s.BulkGetDocumentACL(ctx, foundDocs)
	if err != nil {
		return nil, err
	}

	for docID, acls := range bulkACLs {
		meta, ok := result[docID]
		if !ok {
			continue
		}

		meta.ACL = acls
	}

	return result, nil
}

func (s *PGDocStore) GetDocumentACL(
	ctx context.Context, uuid uuid.UUID,
) ([]ACLEntry, error) {
	aclResult, err := s.reader.GetDocumentACL(ctx, uuid)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch document ACL: %w", err)
	}

	var acl []ACLEntry

	for _, a := range aclResult {
		acl = append(acl, ACLEntry{
			URI:         a.URI,
			Permissions: a.Permissions,
		})
	}

	return acl, nil
}

func (s *PGDocStore) BulkGetDocumentACL(
	ctx context.Context, uuids []uuid.UUID,
) (map[uuid.UUID][]ACLEntry, error) {
	aclResult, err := s.reader.BulkGetDocumentACL(ctx, uuids)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch document ACLs: %w", err)
	}

	result := make(map[uuid.UUID][]ACLEntry, len(uuids))

	for _, a := range aclResult {
		acl := result[a.UUID]

		acl = append(acl, ACLEntry{
			URI:         a.URI,
			Permissions: a.Permissions,
		})

		result[a.UUID] = acl
	}

	return result, nil
}

func (s *PGDocStore) getFullDocumentHeads(
	ctx context.Context, q *postgres.Queries, docUUID uuid.UUID,
) (map[string]StatusHead, error) {
	statuses := make(map[string]StatusHead)

	heads, err := q.GetFullDocumentHeads(ctx, docUUID)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch document heads: %w", err)
	}

	for _, head := range heads {
		status := StatusHead{
			ID:             head.ID,
			Version:        head.Version,
			Creator:        head.CreatorUri,
			Created:        head.Created.Time,
			MetaDocVersion: head.MetaDocVersion.Int64,
			Meta:           head.Meta,
			Language:       head.Language.String,
		}

		statuses[head.Name] = status
	}

	return statuses, nil
}

func (s *PGDocStore) bulkGetFullDocumentHeads(
	ctx context.Context, q *postgres.Queries, docIDs []uuid.UUID,
) (map[uuid.UUID]map[string]StatusHead, error) {
	result := make(map[uuid.UUID]map[string]StatusHead, len(docIDs))

	heads, err := q.BulkGetFullDocumentHeads(ctx, docIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch document heads: %w", err)
	}

	for _, head := range heads {
		statuses, ok := result[head.UUID]
		if !ok {
			statuses = make(map[string]StatusHead)
			result[head.UUID] = statuses
		}

		status := StatusHead{
			ID:             head.ID,
			Version:        head.Version,
			Creator:        head.CreatorUri,
			Created:        head.Created.Time,
			MetaDocVersion: head.MetaDocVersion.Int64,
			Meta:           head.Meta,
			Language:       head.Language.String,
		}

		statuses[head.Name] = status
	}

	return result, nil
}

// ConfigureType implements DocStore.
func (s *PGDocStore) ConfigureType(
	ctx context.Context,
	docType string,
	configuration TypeConfiguration,
) error {
	err := pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.SetTypeConfiguration(ctx,
			postgres.SetTypeConfigurationParams{
				Type: docType,
				// The column is what SelectBoundedDocumentsWithType
				// filters on, the configuration JSON is what
				// GetMatching checks, so they must agree.
				BoundedCollection: configuration.BoundedCollection,
				Configuration:     typeConfigurationToDB(configuration),
			})
		if err != nil {
			return fmt.Errorf("write configuration to database: %w", err)
		}

		err = s.typeConf.Publish(ctx, tx, TypeConfiguredEvent{
			Type: docType,
		})
		if err != nil {
			return fmt.Errorf("publish notification: %w", err)
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("transaction failed: %w", err)
	}

	return nil
}

// GetTypeConfiguration implements DocStore.
func (s *PGDocStore) GetTypeConfiguration(
	ctx context.Context,
	docType string,
) (*TypeConfiguration, error) {
	res, err := s.reader.GetTypeConfiguration(ctx, docType)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, StoreErrorf(ErrCodeNotFound,
			"%q does not have a stored configuration", docType)
	} else if err != nil {
		return nil, fmt.Errorf("read from database: %w", err)
	}

	conf := typeConfigurationFromDB(res.Configuration)

	return &conf, nil
}

// GetTypeConfigurations implements DocStore.
func (s *PGDocStore) GetTypeConfigurations(
	ctx context.Context,
) (map[string]TypeConfiguration, error) {
	res, err := s.reader.GetTypeConfigurations(ctx)
	if err != nil {
		return nil, fmt.Errorf("read from database: %w", err)
	}

	confs := make(map[string]TypeConfiguration, len(res))

	for i := range res {
		confs[res[i].Type] = typeConfigurationFromDB(res[i].Configuration)
	}

	return confs, nil
}

// CheckPermission implements DocStore.
func (s *PGDocStore) CheckPermissions(
	ctx context.Context, req CheckPermissionRequest,
) (CheckPermissionResult, error) {
	ps := make([]string, len(req.Permissions))

	for i := range req.Permissions {
		ps[i] = string(req.Permissions[i])
	}

	access, err := s.reader.CheckPermissions(ctx,
		postgres.CheckPermissionsParams{
			UUID:        req.UUID,
			URI:         req.GranteeURIs,
			Permissions: ps,
		})
	if errors.Is(err, pgx.ErrNoRows) {
		return PermissionCheckNoSuchDocument, nil
	} else if err != nil {
		return PermissionCheckDenied, fmt.Errorf(
			"failed check acl: %w", err)
	}

	switch {
	case access.SystemState.String != "":
		return PermissionCheckSystemLock, nil
	case !access.HasAccess:
		return PermissionCheckDenied, nil
	}

	return PermissionCheckAllowed, nil
}

// lockOps describes the operations that an update performs, and is used to
// determine whether a document lock blocks the update.
type lockOps struct {
	document bool
	status   bool
	acl      bool
}

func checkLock(
	lock Lock,
	token string,
	ops lockOps,
) checkLockResult {
	// We don't need to check the expiration of the lock; that has already
	// been handled in the SQL layer.
	if token == lock.Token {
		return lockCheckAllowed
	}

	// A non-matching token is always an error, regardless of what the
	// update does: the caller believes that it holds a lock that it
	// doesn't.
	if token != "" {
		return lockCheckDenied
	}

	if ops.document {
		return lockCheckDenied
	}

	switch lock.Exclusivity {
	case LockExclusivityDocument:
	case LockExclusivityStatus:
		if ops.status {
			return lockCheckDenied
		}
	case LockExclusivityACL:
		if ops.acl {
			return lockCheckDenied
		}
	case LockExclusivityExclusive:
		if ops.status || ops.acl {
			return lockCheckDenied
		}
	}

	return lockCheckAllowed
}

// lockDeniedError returns the error for a write that checkLock refused. A
// token presented for a document that has no lock, because the lock expired
// or never existed, is refused too, and then there is no holder to report.
func lockDeniedError(lock Lock) error {
	if lock.Token == "" {
		return StoreErrorf(ErrCodeDocumentLock,
			"document locked: the lock token is not valid, the lock may have expired")
	}

	return newLockConflictError(lock)
}

type checkLockResult int

const (
	lockCheckAllowed = iota
	lockCheckDenied
)

// Update implements DocStore.
func (s *PGDocStore) Update(
	ctx context.Context, workflows WorkflowProvider,
	requests []*UpdateRequest,
) (_ []DocumentUpdate, outErr error) {
	var updates []*docUpdateState

	// Check if referenced uploads exist before we start any actual work.
	for _, req := range requests {
		for name, upload := range req.AttachObjects {
			uploadInfo, err := s.reader.GetUpload(ctx, upload.ID)
			if err != nil {
				return nil, fmt.Errorf(
					"unknown upload %s: %w",
					upload.ID, err,
				)
			}

			// Transfer the metadata from the upload row.
			upload.Meta = AssetMetadata{
				Filename: uploadInfo.Meta.Filename,
				Mimetype: uploadInfo.Meta.Mimetype,
				Props:    uploadInfo.Meta.Props,
			}

			req.AttachObjects[name] = upload

			exists, err := s.assets.UploadExists(ctx, upload.ID)
			if err != nil {
				return nil, fmt.Errorf(
					"check if %q (%s) has been uploaded: %w",
					name, upload.ID, err,
				)
			}

			if !exists {
				return nil, StoreErrorf(ErrCodeBadRequest,
					"no object uploaded for %q (%s)",
					name, upload.ID,
				)
			}
		}
	}

	// Do serialisation work before we start a transaction. That way we
	// don't keep row locks or hog connections while doing that
	// busy-work. Likewise we don't even try to statedate the db in the
	// unlikely event that marshalling fails.
	for _, req := range requests {
		state, err := newUpdateState(req)
		if err != nil {
			return nil, err
		}

		updates = append(updates, state)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}

	// We defer a rollback, rollback after commit won't be treated as an
	// error.
	defer pg.Rollback(tx, &outErr)

	q := postgres.New(tx)

	for _, state := range updates {
		info, err := s.UpdatePreflight(ctx, q,
			state.Request.UUID, state.Request.IfMatch, state.MainDocID)
		if err != nil {
			return nil, err
		}

		if !info.Exists && state.Doc == nil {
			return nil, StoreErrorf(ErrCodeNotFound,
				"non-document update for document that doesn't exist")
		}

		state.Version = info.Info.CurrentVersion
		state.CurrentVersion = info.Info.CurrentVersion
		state.Exists = info.Exists
		state.Language = info.Language
		state.IsMetaDoc = info.MainDoc != nil
		state.MainDocType = info.MainDocType
		state.SystemState = info.Info.SystemState.String
		state.Nonce = info.Info.Nonce

		if state.Exists {
			state.Type = info.Info.Type
		} else {
			state.Nonce, err = newGenerationNonce()
			if err != nil {
				return nil, err
			}
		}

		if state.Request.IfWorkflowState != "" {
			wf, err := q.GetWorkflowState(ctx, state.UUID)
			if err != nil {
				return nil, fmt.Errorf("get workflow state: %w", err)
			}

			if wf.Step != state.Request.IfWorkflowState {
				return nil, StoreErrorf(ErrCodeFailedPrecondition,
					"not in the correct workflow state")
			}
		}

		if state.IsMetaDoc && len(state.Request.AttachObjects) > 0 {
			return nil, StoreErrorf(
				ErrCodeBadRequest,
				"objects cannot be attached to meta documents")
		}

		//nolint:nestif
		if state.Exists && state.Doc != nil {
			if isMetaURI(state.Doc.URI) && info.MainDoc == nil {
				return nil, StoreErrorf(ErrCodeBadRequest,
					"cannot change a normal document into a meta document")
			}

			if info.MainDoc != nil {
				expectUUID, expectURI := metaIdentity(*info.MainDoc)

				if state.UUID != expectUUID {
					return nil, StoreErrorf(ErrCodeBadRequest,
						"expected meta document to have the UUID %s based on the main document UUID %s",
						expectUUID, *info.MainDoc,
					)
				}

				if state.Doc.URI != expectURI {
					return nil, StoreErrorf(ErrCodeBadRequest,
						"expected meta document to have the URI %s based on the main document UUID %s",
						expectURI, *info.MainDoc,
					)
				}
			}

			if state.Doc.Type != state.Type {
				return nil, StoreErrorf(ErrCodeBadRequest,
					"cannot change the document type from %q",
					state.Type)
			}
		}

		lock := checkLock(info.Lock, state.Request.LockToken, lockOps{
			document: state.Doc != nil ||
				len(state.Request.AttachObjects) > 0 ||
				len(state.Request.DetachObjects) > 0,
			status: len(state.Request.Status) > 0,
			acl:    len(state.Request.ACL) > 0,
		})
		if lock == lockCheckDenied {
			return nil, lockDeniedError(info.Lock)
		}
	}

	var evts []postgres.OutboxEvent

	for _, state := range updates {
		var (
			initialCreate bool
			startWState   WorkflowState
			wState        WorkflowState
			// docEvtIdx is the index of the document version event in
			// evts, or -1 if this update doesn't create a new version.
			// Used to fold an accompanying ACL update onto it.
			docEvtIdx = -1
		)

		workflow, hasWorkflow := workflows.GetDocumentWorkflow(state.Type)
		trackWorkflow := hasWorkflow && !state.IsMetaDoc

		if hasWorkflow {
			s, err := loadWorkflowState(ctx, q, workflow, state.UUID)
			if err != nil {
				return nil, fmt.Errorf("load workflow state: %w", err)
			}

			wState = s
			startWState = s
		}

		extr, err := s.extractsFromState(ctx, q, state)
		if err != nil {
			return nil, err
		}

		state.Timespans = extr.Timespans
		state.Labels = extr.Labels

		if state.Doc != nil {
			if state.Exists && state.Language != state.Doc.Language {
				state.OldLanguage = state.Language
			}

			state.Language = state.Doc.Language

			version := state.Version + 1

			initialCreate = version == 1

			props := documentVersionProps{
				UUID:               state.UUID,
				Nonce:              state.Nonce,
				Version:            version,
				Type:               state.Type,
				URI:                state.Doc.URI,
				Language:           state.Language,
				Created:            state.Created,
				Creator:            state.Creator,
				MainDocument:       state.Request.MainDocument,
				MainDocumentType:   state.MainDocType,
				MetaJSON:           state.MetaJSON,
				DocJSON:            state.DocJSON,
				Document:           state.Doc,
				Timespans:          state.Timespans,
				IntrinsicTimespans: extr.IntrinsicTimespans,
				Labels:             state.Labels,
				SchemaGeneration:   state.Request.SchemaGeneration,
			}

			err = createNewDocumentVersion(
				ctx, tx, q, props, s.opts.DefaultTZ,
			)
			if !state.Exists && pg.IsConstraintError(err, "document_version_pkey") {
				// We can get collisions on document creation
				// (as there is no row to lock on create),
				// report a create conflict.
				return nil, StoreErrorf(ErrCodeFailedPrecondition,
					"create conflict")
			} else if err != nil {
				return nil, err
			}

			state.Version = version

			evt := postgres.OutboxEvent{
				Event:            string(TypeDocumentVersion),
				UUID:             state.UUID,
				Nonce:            state.Nonce,
				Timestamp:        state.Created,
				Updater:          state.Creator,
				Type:             state.Type,
				Language:         state.Language,
				OldLanguage:      state.OldLanguage,
				MainDocument:     state.Request.MainDocument,
				MainDocumentType: state.MainDocType,
				Version:          state.Version,
				SystemState:      state.SystemState,
				Timespans:        TimespansAsTuples(state.Timespans),
				Labels:           state.Labels,
				SchemaGeneration: state.Request.SchemaGeneration,
			}

			// Add attaches and detaches to the event, we'll act on
			// these later, but they're recorded as part of the
			// document update.
			for name := range state.Request.AttachObjects {
				evt.AttachedObjects = append(evt.AttachedObjects, name)
			}

			evt.DetachedObjects = append(evt.DetachedObjects,
				state.Request.DetachObjects...)

			// Queue up the document version event for the eventlog.
			evts = append(evts, evt)
			docEvtIdx = len(evts) - 1

			// Progress workflow state.
			preState := wState
			wState = workflow.Step(wState, WorkflowStep{
				Version: version,
			})

			// Fold workflow state onto the document event when the
			// version bump either creates the workflow record or
			// resets the step via a checkpoint.
			if trackWorkflow && (initialCreate || !wState.Equal(preState)) {
				evts[docEvtIdx].WorkflowStep = wState.Step
				evts[docEvtIdx].WorkflowCheckpoint = wState.LastCheckpoint
			}
		}

		var metaDocVersion int64

		statusHeads := make(map[string]StatusHead)

		if len(state.Request.Status) > 0 || len(state.Request.IfStatusHeads) > 0 {
			heads, err := s.getFullDocumentHeads(ctx, s.reader,
				state.Request.UUID)
			if err != nil {
				return nil, err
			}

			for name, id := range state.Request.IfStatusHeads {
				current, ok := heads[name]

				switch {
				case id == -1 && !ok:
					continue
				case id == -1 && ok:
					return nil, StoreErrorf(
						ErrCodeFailedPrecondition,
						"status %q exists", name,
					)
				case current.ID != id:
					return nil, StoreErrorf(
						ErrCodeFailedPrecondition,
						"status %q didn't have the expected ID %d",
						name, id,
					)
				}
			}

			mv, err := q.GetMetaDocVersion(ctx, pg.UUID(state.UUID))
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf(
					"read meta document version: %w", err)
			}

			metaDocVersion = mv

			statusHeads = heads
		}

		var (
			lastStatusName *string
			lastStatusID   *int64
		)

		for i, stat := range state.Request.Status {
			statusID := statusHeads[stat.Name].ID + 1

			if stat.Version == 0 {
				stat.Version = state.Version
			}

			status := Status{
				ID:             statusID,
				Creator:        state.Creator,
				Version:        stat.Version,
				Meta:           stat.Meta,
				Created:        state.Created,
				MetaDocVersion: metaDocVersion,
			}

			input, err := s.buildStatusRuleInput(
				ctx, q, state.Request.UUID, state.Type, stat.Name, status,
				state.DocumentUpdate, state.Doc, state.Request.Meta,
				statusHeads, wState,
			)
			if err != nil {
				return nil, err
			}

			violations := workflows.EvaluateRules(input)

			for _, v := range violations {
				if v.AccessViolation {
					return nil, StoreErrorf(
						ErrCodePermissionDenied,
						"status rule violation %q: %s",
						v.Name,
						v.Description)
				}
			}

			if len(violations) > 0 {
				return nil, StoreErrorf(ErrCodeBadRequest,
					"status rule violation: %w", StatusRuleError{
						Violations: violations,
					})
			}

			lang := state.Language

			// If the status is referencing a specific version we'll
			// have to fetch the language of it so that the status
			// language reflects the language of the document.
			if status.Version != -1 && status.Version != state.Version {
				l, err := q.GetVersionLanguage(ctx,
					postgres.GetVersionLanguageParams{
						UUID:    state.Request.UUID,
						Version: status.Version,
					})
				if err != nil {
					return nil, fmt.Errorf(
						"read language of status %q document version: %w",
						stat.Name, err)
				}

				if l.Valid {
					lang = l.String
				}
			}

			err = q.CreateStatusHead(ctx, postgres.CreateStatusHeadParams{
				UUID:       state.Request.UUID,
				Name:       stat.Name,
				Type:       state.Type,
				Version:    status.Version,
				ID:         status.ID,
				Created:    pg.Time(state.Created),
				CreatorUri: state.Creator,
				Language:   lang,
			})
			if err != nil {
				return nil, fmt.Errorf("create status head: %w", err)
			}

			err = q.InsertDocumentStatus(ctx, postgres.InsertDocumentStatusParams{
				UUID:           state.Request.UUID,
				Name:           stat.Name,
				ID:             status.ID,
				Version:        status.Version,
				Created:        pg.Time(state.Created),
				CreatorUri:     state.Creator,
				Meta:           state.StatusMeta[i],
				MetaDocVersion: metaDocVersion,
			})
			if err != nil {
				return nil, fmt.Errorf("insert document status: %w", err)
			}

			var oldLanguage string

			if lang != statusHeads[stat.Name].Language {
				oldLanguage = statusHeads[stat.Name].Language
			}

			// Queue up the status event for the eventlog.
			evts = append(evts, postgres.OutboxEvent{
				Event:            string(TypeNewStatus),
				UUID:             state.Request.UUID,
				Nonce:            state.Nonce,
				Status:           stat.Name,
				StatusID:         status.ID,
				Timestamp:        state.Created,
				Updater:          state.Creator,
				Type:             state.Type,
				Language:         state.Language,
				OldLanguage:      oldLanguage,
				MainDocument:     state.Request.MainDocument,
				MainDocumentType: state.MainDocType,
				Version:          status.Version,
				MetaDocVersion:   metaDocVersion,
				SystemState:      state.SystemState,
				Timespans:        TimespansAsTuples(state.Timespans),
				Labels:           state.Labels,
			})

			statusEvtIdx := len(evts) - 1

			// Progress workflow state
			oldState := wState
			wState = workflow.Step(wState, WorkflowStep{
				Status: &stat,
			})

			// We want a reference to the last status that affected
			// the workflow state.
			if !wState.Equal(oldState) {
				lastStatusName = pointer(stat.Name)
				lastStatusID = pointer(status.ID)

				if trackWorkflow {
					evts[statusEvtIdx].WorkflowStep = wState.Step
					evts[statusEvtIdx].WorkflowCheckpoint = wState.LastCheckpoint
				}
			}
		}

		// TODO: don't update the ACL where it would be a noop.
		aclUpdate := state.Request.ACL

		if len(aclUpdate) == 0 && !state.Exists {
			aclUpdate = state.Request.DefaultACL
		}

		if len(aclUpdate) > 0 {
			err := updateACL(ctx, q, state.Request.UUID, aclUpdate)
			if err != nil {
				return nil, fmt.Errorf("update ACL: %w", err)
			}

			entries := make([]postgres.ACLEntry, len(aclUpdate))

			for i := range aclUpdate {
				entries[i] = postgres.ACLEntry{
					URI:         aclUpdate[i].URI,
					Permissions: aclUpdate[i].Permissions,
				}
			}

			// Fold the ACL onto the document version event when the ACL
			// update accompanies a new version. This keeps the document
			// and its permissions in a single event, so consumers never
			// observe the new version before the ACL it was created with.
			if docEvtIdx >= 0 {
				evts[docEvtIdx].ACL = entries
			}

			// Emit the standalone ACL event when the update isn't folded
			// onto a document event, or when EmitACLEvent forces it back
			// for consumers still depending on the separate event.
			if docEvtIdx < 0 || s.opts.EmitACLEvent {
				evts = append(evts, postgres.OutboxEvent{
					Event:            string(TypeACLUpdate),
					UUID:             state.Request.UUID,
					Version:          state.Version,
					Nonce:            state.Nonce,
					Timestamp:        state.Created,
					Updater:          state.Creator,
					Type:             state.Type,
					ACL:              entries,
					Language:         state.Language,
					MainDocument:     state.Request.MainDocument,
					MainDocumentType: state.MainDocType,
					SystemState:      state.SystemState,
					Timespans:        TimespansAsTuples(state.Timespans),
					Labels:           state.Labels,
				})
			}
		}

		// The workflow state is persisted once per update with the final
		// state; the matching transition is folded onto the document or
		// status event that caused it above. The separate workflow event
		// is only emitted when EmitWorkflowEvent is set, to ease the
		// transition of consumers that still depend on it.
		if trackWorkflow && (initialCreate || !wState.Equal(startWState)) {
			err := q.ChangeWorkflowState(ctx,
				postgres.ChangeWorkflowStateParams{
					UUID:            state.UUID,
					Type:            state.Type,
					Language:        state.Language,
					Updated:         pg.Time(state.Created),
					UpdaterUri:      state.Creator,
					Step:            wState.Step,
					Checkpoint:      wState.LastCheckpoint,
					StatusName:      pg.PText(lastStatusName),
					StatusID:        pg.PInt64(lastStatusID),
					DocumentVersion: state.Version,
				})
			if err != nil {
				return nil, fmt.Errorf("update workflow state: %w", err)
			}

			if s.opts.EmitWorkflowEvent {
				evts = append(evts, postgres.OutboxEvent{
					Event:              string(TypeWorkflow),
					UUID:               state.Request.UUID,
					Nonce:              state.Nonce,
					Version:            state.Version,
					Timestamp:          state.Created,
					Updater:            state.Creator,
					Type:               state.Type,
					Language:           state.Language,
					MainDocument:       state.Request.MainDocument,
					MainDocumentType:   state.MainDocType,
					WorkflowStep:       wState.Step,
					WorkflowCheckpoint: wState.LastCheckpoint,
					SystemState:        state.SystemState,
					Timespans:          TimespansAsTuples(state.Timespans),
					Labels:             state.Labels,
				})
			}
		}
	}

	for _, evt := range evts {
		err := addEventToOutbox(ctx, tx, evt)
		if err != nil {
			return nil, fmt.Errorf("send events: %w", err)
		}
	}

	// Process attachments last, as we want to reasonably certain that the
	// transaction will be a success before we start manipulating the object
	// store.
	revertAttachments, err := s.processAttachments(ctx, q, updates)
	if err != nil {
		return nil, fmt.Errorf("process attachments: %w", err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		// Revert object store changes, any failure to revert an object
		// will be logged. The database entries will still refer to the
		// correct object versions after such a failure, but if f.ex. an
		// object was updated the most recent version of the object will
		// not be the one referenced by the DB, we then run the risk of
		// having the referenced version being deleted by bucket
		// lifecycle policies.
		//
		// TODO: We need dedicated methods that can be used for
		// recovering from such an inconsistent state. As the database
		// is the source of truth it should only require the UUID of a
		// potentially inconsistent document to be able to fix the issue
		// by manipulating the object store and attached_object table.
		revertAttachments()

		return nil, fmt.Errorf("commit: %w", err)
	}

	var res []DocumentUpdate

	for _, up := range updates {
		// Collect intrinsic metrics for document. This is outside of
		// the transaction, and errors are only logged, because it's
		// secondary to actually successfully storing documents.
		if up.Doc != nil && !up.IsMetaDoc {
			s.metr.MeasureDocument(ctx, s, up.UUID, *up.Doc)
		}

		res = append(res, up.DocumentUpdate)
	}

	return res, nil
}

// processAttachments for the updates, on success it returns a function that can
// be called to roll back the changes to the object store.
func (s *PGDocStore) processAttachments(
	ctx context.Context,
	q *postgres.Queries,
	updates []*docUpdateState,
) (_ func(), outErr error) {
	// If we fail we need to roll back the object store updates that have
	// been made. This is tricky stuff as we never can guarantee any real
	// consistency with the object store, but this will have to be on an
	// best effort basis.
	var attachRollback []attached

	rollback := func() {
		for _, r := range attachRollback {
			err := s.doAttachmentObjectRevert(ctx, r)
			if err != nil {
				// Log the failure, flag for human review using an alert code.
				s.logger.ErrorContext(ctx,
					"failed to revert attached object",
					elephantine.LogKeyError, err,
					elephantine.LogKeyAlertCode, "attachment_object_rollback",
					elephantine.LogKeyDocumentUUID, r.Document.String(),
					"object_name", r.Name,
				)
			}
		}
	}

	defer func() {
		if outErr == nil || len(attachRollback) == 0 {
			return
		}

		rollback()
	}()

	for _, state := range updates {
		for name, spec := range state.Request.AttachObjects {
			current, err := q.GetAttachedObject(ctx,
				postgres.GetAttachedObjectParams{
					Document: state.UUID,
					Name:     name,
				})
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf(
					"get current %q attachments for %s: %w",
					name, state.UUID, err)
			}

			version := current.Version + 1

			objectVersion, err := s.assets.AttachUpload(ctx, spec.ID, state.UUID, name)
			if err != nil {
				return nil, fmt.Errorf(
					"attach upload %q to document %s as %q: %w",
					spec.ID, state.UUID, name, err,
				)
			}

			attachRollback = append(attachRollback, attached{
				Document:       state.UUID,
				Name:           name,
				CreatedVersion: objectVersion,
			})

			err = q.AddAttachedObject(ctx,
				postgres.AddAttachedObjectParams{
					Document:      state.UUID,
					Name:          name,
					Version:       version,
					ObjectVersion: objectVersion,
					AttachedAt:    state.Version,
					CreatedAt:     pg.Time(state.Created),
					CreatedBy:     state.Creator,
					Meta: postgres.AssetMetadata{
						Filename: spec.Meta.Filename,
						Mimetype: spec.Meta.Mimetype,
						Props:    spec.Meta.Props,
					},
				})
			if err != nil {
				return nil, fmt.Errorf(
					"add attached %q object for document %s: %w",
					name, state.UUID, err)
			}

			err = q.SetCurrentAttachedObject(ctx,
				postgres.SetCurrentAttachedObjectParams{
					Document: state.UUID,
					Name:     name,
					Version:  version,
					Deleted:  false,
				})
			if err != nil {
				return nil, fmt.Errorf(
					"add current attached %q object for document %s: %w",
					name, state.UUID, err)
			}
		}

		for _, name := range state.Request.DetachObjects {
			current, err := q.GetAttachedObject(ctx,
				postgres.GetAttachedObjectParams{
					Document: state.UUID,
					Name:     name,
				})
			if errors.Is(err, pgx.ErrNoRows) || current.Deleted {
				continue
			} else if err != nil {
				return nil, fmt.Errorf(
					"get current %q attachments for %s: %w",
					name, state.UUID, err)
			}

			err = s.assets.DeleteObject(ctx, state.UUID, name)
			if err != nil {
				return nil, fmt.Errorf("delete attached object: %w", err)
			}

			attachRollback = append(attachRollback, attached{
				Document: state.UUID,
				Name:     name,
			})

			err = q.SetCurrentAttachedObject(ctx,
				postgres.SetCurrentAttachedObjectParams{
					Document: state.UUID,
					Name:     name,
					Version:  current.Version,
					Deleted:  true,
				})
			if err != nil {
				return nil, fmt.Errorf(
					"set current attached %q object for document %s as deleted: %w",
					name, state.UUID, err)
			}
		}
	}

	return rollback, nil
}

type DocumentExtracts struct {
	Timespans          []Timespan
	IntrinsicTimespans []Timespan
	Labels             []string
}

// Returns the total timespans for the document and the intrinsic timespans.
func (s *PGDocStore) extractsFromState(
	ctx context.Context, q *postgres.Queries, state *docUpdateState,
) (*DocumentExtracts, error) {
	rows, err := q.GetDeliverableTimeranges(ctx, state.UUID)
	if err != nil {
		return nil, fmt.Errorf("get deliverable time ranges: %w", err)
	}

	ranges := make([]pgtype.Range[pgtype.Timestamptz], len(rows))

	for i := range rows {
		ranges[i] = rows[i].Timerange
	}

	docSpans := NormaliseTimespans(
		TimestampRangesToTimespans(ranges),
		time.UTC)

	var (
		intrinsicTS  []Timespan
		intrinsicLbl []string
	)

	if state.Doc != nil {
		spans, err := s.opts.TypeConfigurations.TimespansForDocument(
			ctx, *state.Doc)
		if err != nil {
			return nil, fmt.Errorf(
				"extract document timespans: %w", err)
		}

		intrinsicTS = spans

		lbls, err := s.opts.TypeConfigurations.LabelsForDocument(
			ctx, *state.Doc)
		if err != nil {
			return nil, fmt.Errorf(
				"extract document labels: %w", err)
		}

		intrinsicLbl = append(intrinsicLbl, lbls...)
	} else if state.Exists {
		info, err := q.GetDocumentVersionSearchInfo(ctx,
			postgres.GetDocumentVersionSearchInfoParams{
				UUID:    state.UUID,
				Version: state.CurrentVersion,
			})
		if err != nil {
			return nil, fmt.Errorf(
				"get intrinsic time from db: %w", err)
		}

		intrinsicTS = NormaliseTimespans(
			TimestampRangesToTimespans(info.Time),
			time.UTC)

		intrinsicLbl = append(intrinsicLbl, info.Labels...)
	}

	docSpans = append(docSpans, intrinsicTS...)

	slices.Sort(intrinsicLbl)

	return &DocumentExtracts{
		Timespans:          MergeTimespans(docSpans, 1*time.Second),
		IntrinsicTimespans: intrinsicTS,
		Labels:             slices.Compact(intrinsicLbl),
	}, nil
}

// Attached objects that should be rolled back to previous version, or deleted.
type attached struct {
	Document       uuid.UUID
	DocVersion     int64
	Name           string
	CreatedVersion string
}

func (s *PGDocStore) doAttachmentObjectRevert(
	ctx context.Context, a attached,
) (outErr error) {
	// Detach the context cancellation from the parent context, if we get to
	// this point we don't want to allow cancellation.
	ctx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		10*time.Second,
	)
	defer cancel()

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("start transaction: %w", err)
	}

	defer pg.Rollback(tx, &outErr)

	q := postgres.New(tx)

	// We run a pre-flight request for an optimistic lock check (and to get
	// a for-update-lock on the document row). If the document has been
	// updated between our failure and the revert we will have to give up
	// and flag the problem for human review.
	_, err = s.UpdatePreflight(ctx, q,
		a.Document, a.DocVersion, nil)
	if err != nil {
		return fmt.Errorf("acquire optimistic lock: %w", err)
	}

	var doesntExist bool

	current, err := q.GetAttachedObject(ctx,
		postgres.GetAttachedObjectParams{
			Document: a.Document,
			Name:     a.Name,
		})
	if errors.Is(err, pgx.ErrNoRows) {
		doesntExist = true
	} else if err != nil {
		return fmt.Errorf("read information about current attachment: %w", err)
	}

	switch {
	// Reverting first time creation.
	case doesntExist && a.CreatedVersion != "":
		err := s.assets.DeleteObject(ctx, a.Document, a.Name)
		if err != nil {
			return fmt.Errorf("delete object: %w", err)
		}
	// Reverting detach (delete) of object that didn't exist. This shouldn't
	// happen as we treat a detach of something that doesn't exist as a noop
	// and no rollback should be queued, but keeping this for case
	// completeness - belt and suspenders.
	case doesntExist && a.CreatedVersion == "":
		return nil
	// Reverting a new version that replaced previous version - or a delete
	// of the attached object. Either way we need to restore the last
	// version.
	default:
		newVersion, err := s.assets.RevertObject(
			ctx, a.Document, a.Name, current.ObjectVersion)
		if err != nil {
			return fmt.Errorf(
				"revert back to object version %q: %w",
				current.ObjectVersion, err)
		}

		// Update the object version of the current version so that it
		// refers to the version created by the revert.
		err = q.ChangeAttachedObjectVersion(ctx,
			postgres.ChangeAttachedObjectVersionParams{
				Document:      a.Document,
				Name:          a.Name,
				Version:       current.Version,
				ObjectVersion: newVersion,
			})
		if err != nil {
			return fmt.Errorf("set object version to reverted object version: %w", err)
		}
	}

	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("commit object revert: %w", err)
	}

	return nil
}

// CreateUpload implements DocStore.
func (s *PGDocStore) CreateUpload(
	ctx context.Context,
	upload Upload,
) error {
	err := s.reader.CreateUpload(ctx, postgres.CreateUploadParams{
		ID:        upload.ID,
		CreatedAt: pg.Time(upload.CreatedAt),
		CreatedBy: upload.CreatedBy,
		Meta: postgres.AssetMetadata{
			Filename: upload.Meta.Filename,
			Mimetype: upload.Meta.Mimetype,
			Props:    upload.Meta.Props,
		},
	})
	if err != nil {
		return fmt.Errorf("insert upload row: %w", err)
	}

	return nil
}

// GetAttachments implements DocStore.
func (s *PGDocStore) GetAttachments(
	ctx context.Context,
	documents []uuid.UUID,
	attachment string,
	getDownloadLink bool,
) ([]AttachmentDetails, error) {
	rows, err := s.reader.GetAttachmentsForDocuments(ctx,
		postgres.GetAttachmentsForDocumentsParams{
			Documents: documents,
			Name:      attachment,
		})
	if err != nil {
		return nil, fmt.Errorf("read from database: %w", err)
	}

	res := make([]AttachmentDetails, len(rows))

	for i := range rows {
		var dlLink string

		if getDownloadLink {
			l, err := s.assets.CreateDownloadURL(ctx,
				rows[i].Document,
				rows[i].Name)
			if err != nil {
				return nil, fmt.Errorf("create download link: %w", err)
			}

			dlLink = l
		}

		res[i] = AttachmentDetails{
			Document:     rows[i].Document,
			Name:         rows[i].Name,
			Version:      rows[i].Version,
			DownloadLink: dlLink,
			Filename:     rows[i].Meta.Filename,
			ContentType:  rows[i].Meta.Mimetype,
		}
	}

	return res, nil
}

// GetDeliverableInfo implements DocStore.
func (s *PGDocStore) GetDeliverableInfo(ctx context.Context, id uuid.UUID) (DeliverableInfo, error) {
	info, err := s.reader.GetDeliverableInfo(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return DeliverableInfo{
			UUID:            id,
			HasPlanningInfo: false,
		}, nil
	} else if err != nil {
		return DeliverableInfo{}, fmt.Errorf("read from database: %w", err)
	}

	return DeliverableInfo{
		UUID:            id,
		HasPlanningInfo: true,
		PlanningUUID:    &info.PlanningUuid,
		AssignmentUUID:  &info.AssignmentUuid,
		EventUUID:       pg.ToUUIDPointer(info.EventUuid),
	}, nil
}

// BulkGetDeliverableInfo implements DocStore.
func (s *PGDocStore) BulkGetDeliverableInfo(
	ctx context.Context, uuids []uuid.UUID,
) ([]DeliverableInfo, error) {
	rows, err := s.reader.BulkGetDeliverableInfo(ctx, uuids)
	if err != nil {
		return nil, fmt.Errorf("read from database: %w", err)
	}

	result := make([]DeliverableInfo, len(rows))

	for i, r := range rows {
		result[i] = DeliverableInfo{
			UUID:            r.DeliverableUuid,
			HasPlanningInfo: true,
			PlanningUUID:    &r.PlanningUuid,
			AssignmentUUID:  &r.AssignmentUuid,
			EventUUID:       pg.ToUUIDPointer(r.EventUuid),
		}
	}

	return result, nil
}

// BulkGetAssignmentInfo implements DocStore.
func (s *PGDocStore) BulkGetAssignmentInfo(
	ctx context.Context, uuids []uuid.UUID,
) ([]AssignmentInfo, error) {
	rows, err := s.reader.BulkGetAssignmentInfo(ctx, uuids)
	if err != nil {
		return nil, fmt.Errorf("read from database: %w", err)
	}

	result := make([]AssignmentInfo, len(rows))

	for i, r := range rows {
		result[i] = AssignmentInfo{
			UUID:         r.AssignmentUuid,
			PlanningUUID: r.PlanningUuid,
			EventUUID:    pg.ToUUIDPointer(r.EventUuid),
			Deliverables: r.DeliverableUuids,
		}
	}

	return result, nil
}

func pointer[T any](v T) *T {
	return &v
}

func loadWorkflowState(
	ctx context.Context, q *postgres.Queries,
	workflow DocumentWorkflow, id uuid.UUID,
) (WorkflowState, error) {
	row, err := q.GetWorkflowState(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return workflow.Start(), nil
	} else if err != nil {
		return WorkflowState{}, fmt.Errorf("read from database: %w", err)
	}

	return WorkflowState{
		Step:           row.Step,
		LastCheckpoint: row.Checkpoint,
	}, nil
}

type documentVersionProps struct {
	UUID               uuid.UUID
	Nonce              uuid.UUID
	Version            int64
	Type               string
	URI                string
	Language           string
	Created            time.Time
	Creator            string
	MainDocument       *uuid.UUID
	MainDocumentType   string
	MetaJSON           []byte
	DocJSON            []byte
	Document           *newsdoc.Document
	Timespans          []Timespan
	IntrinsicTimespans []Timespan
	Labels             []string
	SchemaGeneration   int64
}

func createNewDocumentVersion(
	ctx context.Context,
	tx pgx.Tx,
	q *postgres.Queries,
	props documentVersionProps,
	defaultTZ *time.Location,
) error {
	err := q.UpsertDocument(ctx, postgres.UpsertDocumentParams{
		UUID:        props.UUID,
		Nonce:       props.Nonce,
		URI:         props.URI,
		Type:        props.Type,
		Version:     props.Version,
		Created:     pg.Time(props.Created),
		CreatorUri:  props.Creator,
		Language:    pg.TextOrNull(props.Language),
		MainDoc:     pg.PUUID(props.MainDocument),
		MainDocType: pg.TextOrNull(props.MainDocumentType),
		Time:        TimespansToTimestampMultiranges(props.Timespans),
		Labels:      props.Labels,
	})
	if pg.IsConstraintError(err, "document_uri_key") {
		return StoreErrorf(ErrCodeDuplicateURI,
			"duplicate URI: %s", props.URI)
	} else if err != nil {
		return fmt.Errorf(
			"failed to create document in database: %w", err)
	}

	err = q.CreateDocumentVersion(ctx, postgres.CreateDocumentVersionParams{
		UUID:             props.UUID,
		Version:          props.Version,
		Created:          pg.Time(props.Created),
		CreatorUri:       props.Creator,
		Meta:             props.MetaJSON,
		Language:         pg.Text(props.Language),
		DocumentData:     props.DocJSON,
		Time:             TimespansToTimestampMultiranges(props.IntrinsicTimespans),
		Labels:           props.Labels,
		SchemaGeneration: props.SchemaGeneration,
	})
	if err != nil {
		return fmt.Errorf(
			"failed to create version in database: %w", err)
	}

	// TODO: I'm a bit unsure about this now, was it a good idea to have a
	// document type that gets special treatment? UPDATE: this was validated
	// by the need for deliverables to be oriented in time according to
	// their assignment ...I think. Still not 100% happy with this.
	if props.Type == "core/planning-item" {
		doc := props.Document
		if doc == nil {
			var d newsdoc.Document

			err := json.Unmarshal(props.DocJSON, &d)
			if err != nil {
				return fmt.Errorf("unmarshal full document: %w", err)
			}

			doc = &d
		}

		err = planning.UpdateDatabase(ctx, tx,
			*doc, props.Version, loadTZ, defaultTZ)
		if err != nil {
			return fmt.Errorf(
				"failed to update planning data: %w", err)
		}
	}

	return nil
}

type docUpdateState struct {
	DocumentUpdate

	Request    *UpdateRequest
	Doc        *newsdoc.Document
	DocJSON    []byte
	MetaJSON   []byte
	StatusMeta []map[string]string

	Type        string
	Nonce       uuid.UUID
	Timespans   []Timespan
	Labels      []string
	Exists      bool
	Language    string
	OldLanguage string
	IsMetaDoc   bool
	MainDocID   *uuid.UUID
	MainDocType string
	SystemState string
}

func newUpdateState(req *UpdateRequest) (*docUpdateState, error) {
	state := docUpdateState{
		DocumentUpdate: DocumentUpdate{
			UUID:    req.UUID,
			Created: req.Updated,
			Creator: req.Updater,
			Meta:    req.Meta,
		},
		Request:    req,
		Doc:        req.Document,
		StatusMeta: make([]map[string]string, len(req.Status)),
		MainDocID:  req.MainDocument,
	}

	if state.Doc != nil {
		state.Type = state.Doc.Type

		dj, err := json.Marshal(state.Doc)
		if err != nil {
			return nil, fmt.Errorf(
				"failed to marshal document for storage: %w", err)
		}

		state.DocJSON = dj
	}

	if len(state.Request.Meta) > 0 {
		mj, err := json.Marshal(state.Request.Meta)
		if err != nil {
			return nil, fmt.Errorf(
				"failed to marshal metadata for storage: %w", err)
		}

		state.MetaJSON = mj
	}

	for i, stat := range state.Request.Status {
		state.StatusMeta[i] = stat.Meta
	}

	return &state, nil
}

func (s *PGDocStore) buildStatusRuleInput(
	ctx context.Context, q *postgres.Queries,
	uuid uuid.UUID, docType string, name string, status Status,
	up DocumentUpdate, d *newsdoc.Document, versionMeta newsdoc.DataMap,
	statusHeads map[string]StatusHead, wState WorkflowState,
) (StatusRuleInput, error) {
	input := StatusRuleInput{
		Name:          name,
		Status:        status,
		Update:        up,
		Heads:         statusHeads,
		WorkflowState: wState,
	}

	auth, ok := elephantine.GetAuthInfo(ctx)
	if ok {
		input.User = auth.Claims
	}

	if d != nil && status.Version == up.Version {
		input.Document = *d
		input.VersionMeta = versionMeta
	} else if d == nil && input.Status.Version != -1 {
		d, meta, err := s.loadDocument(
			ctx, q, uuid, status.Version)
		if errors.Is(err, pgx.ErrNoRows) {
			return StatusRuleInput{}, StoreErrorf(
				ErrCodeNotFound, "cannot set a status for a version that doesn't exist")
		} else if err != nil {
			return StatusRuleInput{}, fmt.Errorf(
				"failed to retrieve document for rule evaluation: %w", err)
		}

		input.VersionMeta = meta
		input.Document = *d
	}

	// Make sure the document type is available even when no concrete
	// version is loaded (e.g. unpublish requests with status version -1).
	// EvaluateRules matches rules by Document.Type.
	if input.Document.Type == "" {
		input.Document.Type = docType
	}

	return input, nil
}

func (s *PGDocStore) loadDocument(
	ctx context.Context, q *postgres.Queries,
	uuid uuid.UUID, version int64,
) (*newsdoc.Document, newsdoc.DataMap, error) {
	docV, err := q.GetFullVersion(ctx,
		postgres.GetFullVersionParams{
			UUID:    uuid,
			Version: version,
		})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load document data: %w", err)
	}

	if docV.DocumentData == nil {
		// TODO: take pruned document versions into account
		return nil, nil, errors.New(
			"no support for retrieving archived versions yet")
	}

	// TODO: should we restore pruned document data based on some condition
	// here? If a new status is created that refers to a previouly pruned
	// version we would probably like for it to be available later.

	var d newsdoc.Document

	err = json.Unmarshal(docV.DocumentData, &d)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"failed to parse stored document: %w", err)
	}

	meta := make(newsdoc.DataMap)

	if docV.Meta != nil {
		err = json.Unmarshal(docV.Meta, &meta)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"failed to parse stored document version meta: %w", err)
		}
	}

	return &d, meta, nil
}

func (s *PGDocStore) UpdateStatus(
	ctx context.Context, req UpdateStatusRequest,
) error {
	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.UpdateStatus(ctx, postgres.UpdateStatusParams{
			Type:     req.Type,
			Name:     req.Name,
			Disabled: req.Disabled,
		})
		if err != nil {
			return fmt.Errorf("failed to update status: %w", err)
		}

		err = s.workflows.Publish(ctx, tx, WorkflowEvent{
			Type: WorkflowEventTypeStatusChange,
			Name: req.Name,
		})
		if err != nil {
			return fmt.Errorf("failed to send workflow update notification: %w", err)
		}

		return nil
	})
}

func (s *PGDocStore) GetStatuses(ctx context.Context, docType string) ([]DocumentStatus, error) {
	res, err := s.reader.GetActiveStatuses(ctx, pg.TextOrNull(docType))
	if err != nil {
		return nil, fmt.Errorf("failed to get active statuses: %w", err)
	}

	var list []DocumentStatus

	for i := range res {
		list = append(list, DocumentStatus{
			Type: res[i].Type,
			Name: res[i].Name,
		})
	}

	return list, nil
}

func (s *PGDocStore) UpdateStatusRule(
	ctx context.Context, rule StatusRule,
) error {
	if len(rule.AppliesTo) == 0 {
		return StoreErrorf(ErrCodeBadRequest,
			"applies_to cannot be empty")
	}

	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.UpdateStatusRule(ctx, postgres.UpdateStatusRuleParams{
			Type:        rule.Type,
			Name:        rule.Name,
			Description: rule.Description,
			AccessRule:  rule.AccessRule,
			AppliesTo:   rule.AppliesTo,
			Expression:  rule.Expression,
		})
		if err != nil {
			return fmt.Errorf("failed to update status rule: %w", err)
		}

		err = s.workflows.Publish(ctx, tx, WorkflowEvent{
			Type:    WorkflowEventTypeStatusRuleChange,
			DocType: rule.Type,
			Name:    rule.Name,
		})
		if err != nil {
			return fmt.Errorf("failed to send workflow update notification: %w", err)
		}

		return nil
	})
}

func (s *PGDocStore) DeleteStatusRule(
	ctx context.Context, docType string, name string,
) error {
	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.DeleteStatusRule(ctx, postgres.DeleteStatusRuleParams{
			Type: docType,
			Name: name,
		})
		if err != nil {
			return fmt.Errorf("failed to delete status rule: %w", err)
		}

		err = s.workflows.Publish(ctx, tx, WorkflowEvent{
			Type:    WorkflowEventTypeStatusRuleChange,
			DocType: docType,
			Name:    name,
		})
		if err != nil {
			return fmt.Errorf("failed to send workflow update notification: %w", err)
		}

		return nil
	})
}

func (s *PGDocStore) GetDocumentWorkflows(
	ctx context.Context,
) ([]DocumentWorkflow, error) {
	res, err := s.reader.GetDocumentWorkflows(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch workflows: %w", err)
	}

	var list []DocumentWorkflow

	for _, row := range res {
		wf := DocumentWorkflow{
			Type:       row.Type,
			Updated:    row.Updated.Time,
			UpdaterURI: row.UpdaterUri,
		}

		err := json.Unmarshal(row.Configuration, &wf.Configuration)
		if err != nil {
			s.logger.Error("invalid document workflow for %q: %w", row.Type, err)

			continue
		}

		list = append(list, wf)
	}

	return list, nil
}

func (s *PGDocStore) GetDocumentWorkflow(
	ctx context.Context, docType string,
) (DocumentWorkflow, error) {
	var _z DocumentWorkflow

	row, err := s.reader.GetDocumentWorkflow(ctx, docType)
	if errors.Is(err, pgx.ErrNoRows) {
		return _z, StoreErrorf(ErrCodeNotFound, "no workflow defined")
	} else if err != nil {
		return _z, fmt.Errorf("failed to fetch workflow: %w", err)
	}

	wf := DocumentWorkflow{
		Type:       row.Type,
		Updated:    row.Updated.Time,
		UpdaterURI: row.UpdaterUri,
	}

	err = json.Unmarshal(row.Configuration, &wf.Configuration)
	if err != nil {
		return _z, fmt.Errorf("invalid document workflow for %q: %w", row.Type, err)
	}

	return wf, nil
}

func (s *PGDocStore) SetDocumentWorkflow(
	ctx context.Context, workflow DocumentWorkflow,
) error {
	config, err := json.Marshal(workflow.Configuration)
	if err != nil {
		return fmt.Errorf("marshal configuration for storage: %w", err)
	}

	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.SetDocumentWorkflow(ctx,
			postgres.SetDocumentWorkflowParams{
				Type:          workflow.Type,
				Updated:       pg.Time(workflow.Updated),
				UpdaterUri:    workflow.UpdaterURI,
				Configuration: config,
			})
		if err != nil {
			return fmt.Errorf("failed to update workflow: %w", err)
		}

		err = s.workflows.Publish(ctx, tx, WorkflowEvent{
			Type:    WorkflowEventTypeWorkflowChange,
			DocType: workflow.Type,
		})
		if err != nil {
			return fmt.Errorf("failed to send workflow update notification: %w", err)
		}

		return nil
	})
}

func (s *PGDocStore) DeleteDocumentWorkflow(
	ctx context.Context, docType string,
) error {
	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		affected, err := q.DeleteDocumentWorkflow(ctx, docType)
		if err != nil {
			return fmt.Errorf("failed to delete workflow: %w", err)
		}

		// Don't notify if nothing was deleted.
		if affected == 0 {
			return nil
		}

		err = s.workflows.Publish(ctx, tx, WorkflowEvent{
			Type:    WorkflowEventTypeWorkflowChange,
			DocType: docType,
		})
		if err != nil {
			return fmt.Errorf("failed to send workflow update notification: %w", err)
		}

		return nil
	})
}

func (s *PGDocStore) GetStatusRules(ctx context.Context) ([]StatusRule, error) {
	res, err := s.reader.GetStatusRules(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch status rules: %w", err)
	}

	var list []StatusRule

	for _, row := range res {
		list = append(list, StatusRule{
			Type:        row.Type,
			Name:        row.Name,
			Description: row.Description,
			AccessRule:  row.AccessRule,
			AppliesTo:   row.AppliesTo,
			Expression:  row.Expression,
		})
	}

	return list, nil
}

type StatusRuleError struct {
	Violations []StatusRuleViolation
}

func (err StatusRuleError) Error() string {
	var rules []string

	for i := range err.Violations {
		rules = append(rules, err.Violations[i].Name)
	}

	return fmt.Sprintf("violates the following status rules: %s",
		strings.Join(rules, ", "))
}

// GetTypeOfDocument implements DocStore.
func (s *PGDocStore) GetTypeOfDocument(ctx context.Context, uuid uuid.UUID) (string, error) {
	t, err := s.reader.GetTypeOfDocument(ctx, uuid)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", StoreErrorf(ErrCodeNotFound, "no such document")
	} else if err != nil {
		return "", fmt.Errorf("query failed: %w", err)
	}

	return t, nil
}

// GetMetaTypes implements SchemaStore.
func (s *PGDocStore) GetMetaTypes(ctx context.Context) ([]MetaTypeInfo, error) {
	rows, err := s.reader.GetMetaTypesWithUse(ctx)
	if err != nil {
		return nil, fmt.Errorf("list meta type use: %w", err)
	}

	m := make(map[string]*MetaTypeInfo)

	for _, r := range rows {
		info, ok := m[r.MetaType]
		if !ok {
			info = &MetaTypeInfo{
				Name: r.MetaType,
			}

			m[info.Name] = info
		}

		if r.MainType.Valid {
			info.UsedBy = append(info.UsedBy, r.MainType.String)
		}
	}

	res := make([]MetaTypeInfo, 0, len(m))

	// Ensure stable sort after using a intermediate map.
	keys := slices.Collect(maps.Keys(m))

	slices.Sort(keys)

	for _, key := range keys {
		res = append(res, *m[key])
	}

	return res, nil
}

type DocumentMetaType struct {
	MetaType       string
	IsMetaDocument bool
	Exists         bool
}

// GetMetaTypeForDocument implements DocStore.
func (s *PGDocStore) GetMetaTypeForDocument(
	ctx context.Context, uuid uuid.UUID,
) (DocumentMetaType, error) {
	t, err := s.reader.CheckMetaDocumentType(ctx, uuid)
	if errors.Is(err, pgx.ErrNoRows) {
		return DocumentMetaType{}, nil
	} else if err != nil {
		return DocumentMetaType{}, fmt.Errorf("query failed: %w", err)
	}

	return DocumentMetaType{
		MetaType:       t.MetaType,
		IsMetaDocument: t.IsMetaDoc.Bool,
		Exists:         true,
	}, nil
}

// RegisterMetaType implements DocStore.
func (s *PGDocStore) RegisterMetaType(
	ctx context.Context, metaType string, exclusive bool,
) error {
	q := postgres.New(s.pool)

	err := q.RegisterMetaType(ctx, postgres.RegisterMetaTypeParams{
		MetaType:         metaType,
		ExclusiveForMeta: exclusive,
	})
	if err != nil {
		return fmt.Errorf("write to db: %w", err)
	}

	return nil
}

// RegisterMetaTypeUse implements DocStore.
func (s *PGDocStore) RegisterMetaTypeUse(ctx context.Context, mainType string, metaType string) error {
	q := postgres.New(s.pool)

	err := q.RegisterMetaTypeUse(ctx, postgres.RegisterMetaTypeUseParams{
		MainType: mainType,
		MetaType: metaType,
	})

	switch {
	case pg.IsConstraintError(err, "meta_type_use_meta_type_fkey"):
		return StoreErrorf(ErrCodeFailedPrecondition,
			"the meta type hasn't been registered")
	case pg.IsConstraintError(err, "meta_type_use_pkey"):
		return StoreErrorf(ErrCodeExists,
			"the meta document use has already been registered")
	case err != nil:
		return fmt.Errorf("write to db: %w", err)
	}

	return nil
}

func (s *PGDocStore) GetSchemaVersions(
	ctx context.Context,
) (map[string]string, error) {
	versions, err := s.reader.GetSchemaVersions(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read from db: %w", err)
	}

	res := make(map[string]string)

	for _, r := range versions {
		res[r.Name] = r.Version
	}

	return res, nil
}

func (s *PGDocStore) Lock(ctx context.Context, req LockRequest) (LockResult, error) {
	now := time.Now()
	expires := now.Add(time.Millisecond * time.Duration(req.TTL))

	if req.Exclusivity == "" {
		req.Exclusivity = LockExclusivityDocument
	}

	res := LockResult{
		Created: now,
		Expires: expires,
		Token:   uuid.NewString(),
	}

	err := pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		info, err := s.UpdatePreflight(ctx, q, req.UUID, 0, nil)
		if err != nil {
			return err
		}

		if info.MainDoc != nil {
			return StoreErrorf(ErrCodeBadRequest, "meta documents cannot be locked")
		}

		if !info.Exists {
			return StoreErrorf(ErrCodeNotFound, "document uuid not found")
		}

		if info.Lock.Token != "" {
			return newLockConflictError(info.Lock)
		}

		err = q.DeleteExpiredDocumentLock(ctx, postgres.DeleteExpiredDocumentLockParams{
			Cutoff: pg.Time(now),
			Uuids:  []uuid.UUID{req.UUID},
		})
		if err != nil {
			return fmt.Errorf("could not delete expired locks: %w", err)
		}

		err = q.InsertDocumentLock(ctx, postgres.InsertDocumentLockParams{
			UUID:        req.UUID,
			Token:       res.Token,
			Created:     pg.Time(now),
			Expires:     pg.Time(expires),
			URI:         pg.TextOrNull(req.URI),
			App:         pg.TextOrNull(req.App),
			Comment:     pg.TextOrNull(req.Comment),
			Exclusivity: string(req.Exclusivity),
		})
		if err != nil {
			return fmt.Errorf("failed to insert document lock: %w", err)
		}

		return nil
	})
	if err != nil {
		return LockResult{}, err
	}

	return res, nil
}

func (s *PGDocStore) UpdateLock(ctx context.Context, req UpdateLockRequest) (LockResult, error) {
	now := time.Now()
	expires := now.Add(time.Millisecond * time.Duration(req.TTL))

	res := LockResult{
		Created: now,
		Expires: expires,
		Token:   req.Token,
	}

	err := pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		info, err := s.UpdatePreflight(ctx, q, req.UUID, 0, nil)
		if err != nil {
			return err
		}

		if !info.Exists {
			return StoreErrorf(ErrCodeNotFound, "not found")
		}

		if info.Lock.Token == "" {
			return StoreErrorf(ErrCodeNoSuchLock, "not locked")
		}

		if req.Token != info.Lock.Token {
			return StoreErrorf(ErrCodeDocumentLock, "invalid lock token")
		}

		err = q.UpdateDocumentLock(ctx, postgres.UpdateDocumentLockParams{
			UUID:    req.UUID,
			Expires: pg.Time(expires),
		})
		if err != nil {
			return fmt.Errorf("failed to extend lock: %w", err)
		}

		return nil
	})
	if err != nil {
		return LockResult{}, err
	}

	return res, nil
}

func (s *PGDocStore) Unlock(ctx context.Context, uuid uuid.UUID, token string) error {
	err := pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		info, err := s.UpdatePreflight(ctx, q, uuid, 0, nil)
		if err != nil {
			return err
		}

		if !info.Exists || info.Lock.Token == "" {
			return nil
		}

		if info.Lock.Token != token {
			return StoreErrorf(ErrCodeDocumentLock, "document locked")
		}

		deleted, err := s.reader.DeleteDocumentLock(ctx, postgres.DeleteDocumentLockParams{
			UUID:  uuid,
			Token: token,
		})
		if err != nil {
			return fmt.Errorf("could not delete lock: %w", err)
		}

		if deleted == 0 {
			return errors.New("data constistency error, failed to delete lock")
		}

		return nil
	})
	if err != nil {
		return err
	}

	return nil
}

// RegisterSchema implements DocStore.
func (s *PGDocStore) RegisterSchema(
	ctx context.Context, req RegisterSchemaRequest,
) error {
	spec, err := json.Marshal(req.Specification)
	if err != nil {
		return fmt.Errorf(
			"failed to marshal specification for storage: %w", err)
	}

	err = pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err = q.RegisterSchema(ctx, postgres.RegisterSchemaParams{
			Name:    req.Name,
			Version: req.Version,
			Spec:    spec,
		})
		if pg.IsConstraintError(err, "document_schema_pkey") {
			return StoreErrorf(ErrCodeExists,
				"schema version already exists")
		} else if err != nil {
			return fmt.Errorf("failed to register schema version: %w", err)
		}

		if req.Activate {
			err = s.activateSchema(ctx, tx, req.Name, req.Version)
			if err != nil {
				return fmt.Errorf(
					"failed to activate schema version: %w", err)
			}
		}

		return nil
	})
	if err != nil {
		return err
	}

	return nil
}

// RegisterSchema implements DocStore.
func (s *PGDocStore) ActivateSchema(
	ctx context.Context, name, version string,
) error {
	err := pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		return s.activateSchema(ctx, tx, name, version)
	})
	if pg.IsConstraintError(err, "active_schemas_name_version_fkey") {
		return StoreErrorf(ErrCodeFailedPrecondition, "unknown version")
	} else if err != nil {
		return err
	}

	return nil
}

// RegisterSchema implements DocStore.
func (s *PGDocStore) activateSchema(
	ctx context.Context, tx pgx.Tx, name, version string,
) error {
	q := postgres.New(tx)

	err := q.ActivateSchema(ctx, postgres.ActivateSchemaParams{
		Name:    name,
		Version: version,
	})
	if err != nil {
		return fmt.Errorf(
			"failed to activate schema version: %w", err)
	}

	err = s.schemas.Publish(ctx, tx, SchemaEvent{
		Type: SchemaEventTypeActivation,
		Name: name,
	})
	if err != nil {
		return fmt.Errorf("failed to send schema update notification: %w", err)
	}

	return nil
}

// DeactivateSchema implements DocStore.
func (s *PGDocStore) DeactivateSchema(
	ctx context.Context, name string,
) (outErr error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	// We defer a rollback, rollback after commit won't be treated as an
	// error.
	defer pg.Rollback(tx, &outErr)

	q := postgres.New(tx)

	err = q.DeactivateSchema(ctx, name)
	if err != nil {
		return fmt.Errorf("failed to remove active schema: %w", err)
	}

	err = s.schemas.Publish(ctx, tx, SchemaEvent{
		Type: SchemaEventTypeDeactivation,
		Name: name,
	})
	if err != nil {
		return fmt.Errorf("failed to send schema update notification: %w", err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	return nil
}

// GetActiveSchemas implements DocStore.
func (s *PGDocStore) GetActiveSchemas(
	ctx context.Context,
) ([]*Schema, error) {
	rows, err := s.reader.GetActiveSchemas(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch active schemas: %w", err)
	}

	res := make([]*Schema, len(rows))

	for i := range rows {
		var spec revisor.ConstraintSet

		err := json.Unmarshal(rows[i].Spec, &spec)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid specification for %s@%s in database: %w",
				rows[i].Name, rows[i].Version, err)
		}

		res[i] = &Schema{
			Name:          rows[i].Name,
			Version:       rows[i].Version,
			Specification: spec,
		}
	}

	return res, nil
}

// ListActiveSchemas implements DocStore.
func (s *PGDocStore) ListActiveSchemas(
	ctx context.Context,
) ([]*Schema, error) {
	rows, err := s.reader.ListActiveSchemas(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch active schemas: %w", err)
	}

	res := make([]*Schema, len(rows))

	for i := range rows {
		res[i] = &Schema{
			Name:    rows[i].Name,
			Version: rows[i].Version,
		}
	}

	return res, nil
}

// GetSchema implements DocStore.
func (s *PGDocStore) GetSchema(
	ctx context.Context, name string, version string,
) (*Schema, error) {
	var (
		schema postgres.DocumentSchema
		err    error
	)

	if version == "" {
		schema, err = s.reader.GetActiveSchema(ctx, name)
	} else {
		schema, err = s.reader.GetSchema(ctx, postgres.GetSchemaParams{
			Name:    name,
			Version: version,
		})
	}

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, StoreErrorf(ErrCodeNotFound, "not found")
	} else if err != nil {
		return nil, fmt.Errorf(
			"failed to load schema: %w", err)
	}

	var spec revisor.ConstraintSet

	err = json.Unmarshal(schema.Spec, &spec)
	if err != nil {
		return nil, fmt.Errorf(
			"invalid specification in database: %w", err)
	}

	return &Schema{
		Name:          schema.Name,
		Version:       schema.Version,
		Specification: spec,
	}, nil
}

type EnforcedDeprecations map[string]bool

// GetEnforcedDeprecations implements SchemaLoader.
func (s *PGDocStore) GetEnforcedDeprecations(
	ctx context.Context,
) (EnforcedDeprecations, error) {
	rows, err := s.reader.GetEnforcedDeprecations(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch enforced deprecations: %w", err)
	}

	res := make(EnforcedDeprecations, len(rows))

	for _, l := range rows {
		res[l] = true
	}

	return res, nil
}

// GetDeprecations implements SchemaLoader.
func (s *PGDocStore) GetDeprecations(
	ctx context.Context,
) ([]*Deprecation, error) {
	rows, err := s.reader.GetDeprecations(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch deprecations: %w", err)
	}

	var res []*Deprecation

	for i := range rows {
		deprecation := &Deprecation{
			Label:    rows[i].Label,
			Enforced: rows[i].Enforced,
		}

		res = append(res, deprecation)
	}

	return res, nil
}

// UpdateDeprecation implements SchemaLoader.
func (s *PGDocStore) UpdateDeprecation(
	ctx context.Context, deprecation Deprecation,
) error {
	err := pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.UpdateDeprecation(ctx, postgres.UpdateDeprecationParams{
			Label:    deprecation.Label,
			Enforced: deprecation.Enforced,
		})
		if err != nil {
			return fmt.Errorf("failed to save deprecation to database: %w", err)
		}

		err = s.deprecations.Publish(ctx, tx, DeprecationEvent{
			Label: deprecation.Label,
		})
		if err != nil {
			return fmt.Errorf("failed to send deprecation update notification: %w", err)
		}

		return nil
	})
	if err != nil {
		return err
	}

	return nil
}

// --- Schema generation methods ---

func computeGenerationIdentityHash(
	schemas []RegisterGenerationSchema,
	exemplars []ExemplarInput,
) string {
	var parts []string

	for _, s := range schemas {
		parts = append(parts, fmt.Sprintf("schema:%s@%s", s.Name, s.Version))
	}

	for _, e := range exemplars {
		parts = append(parts, fmt.Sprintf("exemplar:%s@%s", e.Name, e.Version))
	}

	slices.Sort(parts)

	h := sha256.New()

	for _, p := range parts {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}

	return hex.EncodeToString(h.Sum(nil))
}

func schemaGenerationFromRow(
	g postgres.SchemaGeneration,
	schemas []SchemaReference,
) SchemaGeneration {
	gen := SchemaGeneration{
		ID:      g.ID,
		Status:  SchemaGenerationStatus(g.Status),
		Created: g.Created.Time,
		Schemas: schemas,
	}

	if g.Activated.Valid {
		t := g.Activated.Time
		gen.Activated = &t
	}

	if g.Deactivated.Valid {
		t := g.Deactivated.Time
		gen.Deactivated = &t
	}

	return gen
}

func (s *PGDocStore) RegisterGeneration(
	ctx context.Context, req RegisterGenerationStoreRequest,
) (_ int64, outErr error) {
	identityHash := computeGenerationIdentityHash(req.Schemas, req.Exemplars)

	// Check for existing generation with the same hash (idempotency). The
	// requested activation must still be applied to it: returning the ID of a
	// deactivated or pending generation without activating it tells the
	// caller that the registration took effect when nothing changed.
	existing, err := s.reader.GetSchemaGenerationByIdentityHash(ctx, identityHash)
	if err == nil {
		aErr := s.applyRegistrationActivation(
			ctx, existing, req.Activation)
		if aErr != nil {
			return 0, aErr
		}

		return existing.ID, nil
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("look up generation by identity hash: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("start transaction: %w", err)
	}

	defer pg.Rollback(tx, &outErr)

	q := postgres.New(tx)

	now := time.Now()

	// Ensure all schema versions exist in document_schema.
	for _, schema := range req.Schemas {
		specJSON, mErr := json.Marshal(schema.Specification)
		if mErr != nil {
			return 0, fmt.Errorf("marshal spec for %q: %w",
				schema.Name, mErr)
		}

		err = q.EnsureSchema(ctx, postgres.EnsureSchemaParams{
			Name:    schema.Name,
			Version: schema.Version,
			Spec:    specJSON,
		})
		if err != nil {
			return 0, fmt.Errorf("register schema %q v%s: %w",
				schema.Name, schema.Version, err)
		}
	}

	// Determine initial status.
	status := postgres.SchemaGenerationStatusDeactivated

	var activated pgtype.Timestamptz

	switch req.Activation {
	case GenerationStatusActive:
		status = postgres.SchemaGenerationStatusActive
		activated = pg.Time(now)
	case GenerationStatusPending:
		status = postgres.SchemaGenerationStatusPending
	case GenerationStatusDeactivated:
		// Already the default, nothing to do.
	}

	genID, err := q.InsertSchemaGeneration(ctx, postgres.InsertSchemaGenerationParams{
		IdentityHash: identityHash,
		Status:       status,
		Created:      pg.Time(now),
		Activated:    activated,
	})
	if err != nil {
		return 0, fmt.Errorf("insert schema generation: %w", err)
	}

	// Insert schema references.
	for _, schema := range req.Schemas {
		err = q.InsertSchemaGenerationSchema(ctx, postgres.InsertSchemaGenerationSchemaParams{
			GenerationID: genID,
			Name:         schema.Name,
			Version:      schema.Version,
		})
		if err != nil {
			return 0, fmt.Errorf("insert generation schema %q: %w",
				schema.Name, err)
		}
	}

	// Insert exemplars.
	for _, ex := range req.Exemplars {
		err = q.UpsertSchemaExemplar(ctx, postgres.UpsertSchemaExemplarParams{
			Name:     ex.Name,
			Version:  ex.Version,
			DocType:  ex.DocType,
			Document: ex.Document,
		})
		if err != nil {
			return 0, fmt.Errorf("upsert exemplar %q: %w",
				ex.Name, err)
		}

		err = q.InsertSchemaGenerationExemplar(ctx, postgres.InsertSchemaGenerationExemplarParams{
			GenerationID: genID,
			Name:         ex.Name,
			Version:      ex.Version,
		})
		if err != nil {
			return 0, fmt.Errorf("insert generation exemplar %q: %w",
				ex.Name, err)
		}
	}

	// Record creation event.
	_, err = q.InsertSchemaGenerationEvent(ctx, postgres.InsertSchemaGenerationEventParams{
		GenerationID: genID,
		Event:        "created",
		Timestamp:    pg.Time(now),
	})
	if err != nil {
		return 0, fmt.Errorf("insert generation created event: %w", err)
	}

	// Handle activation.
	switch req.Activation {
	case GenerationStatusActive:
		err = s.activateGeneration(ctx, q, genID, now)
		if err != nil {
			return 0, err
		}
	case GenerationStatusPending:
		err = s.setPendingGeneration(ctx, q, genID, now)
		if err != nil {
			return 0, err
		}
	case GenerationStatusDeactivated:
		// Nothing to do, already deactivated.
	}

	// Publish schema update notification.
	err = s.schemas.Publish(ctx, tx, SchemaEvent{
		Type: SchemaEventTypeActivation,
	})
	if err != nil {
		return 0, fmt.Errorf("publish schema event: %w", err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return 0, fmt.Errorf("commit transaction: %w", err)
	}

	return genID, nil
}

// applyRegistrationActivation applies the activation requested in a
// registration to a generation that already exists. Registrations that don't
// ask for activation are left alone rather than deactivating the generation:
// deactivation is the job of SetGenerationStatus, and an unspecified activation
// is indistinguishable from an explicit deactivation by the time we get here.
func (s *PGDocStore) applyRegistrationActivation(
	ctx context.Context,
	gen postgres.SchemaGeneration,
	activation SchemaGenerationStatus,
) error {
	var want postgres.SchemaGenerationStatus

	switch activation {
	case GenerationStatusActive:
		want = postgres.SchemaGenerationStatusActive
	case GenerationStatusPending:
		want = postgres.SchemaGenerationStatusPending
	case GenerationStatusDeactivated:
		return nil
	}

	if want == "" || gen.Status == want {
		return nil
	}

	err := s.SetGenerationStatus(ctx, gen.ID, activation)
	if err != nil {
		return fmt.Errorf(
			"apply %s activation to existing generation %d: %w",
			activation, gen.ID, err)
	}

	return nil
}

func (s *PGDocStore) activateGeneration(
	ctx context.Context, q *postgres.Queries, genID int64, now time.Time,
) error {
	err := q.DeactivateCurrentActiveGeneration(ctx,
		postgres.DeactivateCurrentActiveGenerationParams{
			Deactivated: pg.Time(now),
			ExcludeID:   genID,
		})
	if err != nil {
		return fmt.Errorf("deactivate previous active generation: %w", err)
	}

	err = q.ActivateSchemaGeneration(ctx, postgres.ActivateSchemaGenerationParams{
		Activated: pg.Time(now),
		ID:        genID,
	})
	if err != nil {
		return fmt.Errorf("activate generation: %w", err)
	}

	_, err = q.InsertSchemaGenerationEvent(ctx, postgres.InsertSchemaGenerationEventParams{
		GenerationID: genID,
		Event:        "activated",
		Timestamp:    pg.Time(now),
	})
	if err != nil {
		return fmt.Errorf("insert activated event: %w", err)
	}

	// Sync active_schemas for backward compatibility.
	err = q.ClearActiveSchemas(ctx)
	if err != nil {
		return fmt.Errorf("clear active schemas: %w", err)
	}

	err = q.SyncActiveSchemasFromGeneration(ctx, genID)
	if err != nil {
		return fmt.Errorf("sync active schemas: %w", err)
	}

	return nil
}

func (s *PGDocStore) setPendingGeneration(
	ctx context.Context, q *postgres.Queries, genID int64, now time.Time,
) error {
	// Deactivate any existing pending generation.
	err := q.DeactivateCurrentPendingGeneration(ctx,
		postgres.DeactivateCurrentPendingGenerationParams{
			Deactivated: pg.Time(now),
			ExcludeID:   genID,
		})
	if err != nil {
		return fmt.Errorf("deactivate previous pending generation: %w", err)
	}

	err = q.SetSchemaGenerationPending(ctx, genID)
	if err != nil {
		return fmt.Errorf("set generation pending: %w", err)
	}

	_, err = q.InsertSchemaGenerationEvent(ctx, postgres.InsertSchemaGenerationEventParams{
		GenerationID: genID,
		Event:        "pending",
		Timestamp:    pg.Time(now),
	})
	if err != nil {
		return fmt.Errorf("insert pending event: %w", err)
	}

	return nil
}

func (s *PGDocStore) SetGenerationStatus(
	ctx context.Context, id int64, activation SchemaGenerationStatus,
) error {
	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		gen, err := q.GetSchemaGeneration(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return StoreErrorf(ErrCodeNotFound, "generation %d not found", id)
		} else if err != nil {
			return fmt.Errorf("get generation: %w", err)
		}

		now := time.Now()

		switch activation {
		case GenerationStatusActive:
			err = s.activateGeneration(ctx, q, id, now)
			if err != nil {
				return err
			}

		case GenerationStatusPending:
			err = s.setPendingGeneration(ctx, q, id, now)
			if err != nil {
				return err
			}

		case GenerationStatusDeactivated:
			if gen.Status == postgres.SchemaGenerationStatusActive {
				return StoreErrorf(ErrCodeBadRequest,
					"cannot deactivate an active generation")
			}

			err = q.DeactivateSchemaGeneration(ctx, postgres.DeactivateSchemaGenerationParams{
				Deactivated: pg.Time(now),
				ID:          id,
			})
			if err != nil {
				return fmt.Errorf("deactivate generation: %w", err)
			}

			_, err = q.InsertSchemaGenerationEvent(ctx, postgres.InsertSchemaGenerationEventParams{
				GenerationID: id,
				Event:        "deactivated",
				Timestamp:    pg.Time(now),
			})
			if err != nil {
				return fmt.Errorf("insert deactivated event: %w", err)
			}
		}

		err = s.schemas.Publish(ctx, tx, SchemaEvent{
			Type: SchemaEventTypeActivation,
		})
		if err != nil {
			return fmt.Errorf("publish schema event: %w", err)
		}

		return nil
	})
}

func (s *PGDocStore) ListGenerations(
	ctx context.Context, before int64,
) ([]SchemaGeneration, error) {
	rows, err := s.reader.ListSchemaGenerations(ctx, before)
	if err != nil {
		return nil, fmt.Errorf("list generations: %w", err)
	}

	var result []SchemaGeneration

	for _, row := range rows {
		schemas, sErr := s.reader.GetSchemaGenerationSchemas(ctx, row.ID)
		if sErr != nil {
			return nil, fmt.Errorf("get schemas for generation %d: %w",
				row.ID, sErr)
		}

		refs := make([]SchemaReference, len(schemas))
		for i, sr := range schemas {
			refs[i] = SchemaReference{
				Name:    sr.Name,
				Version: sr.Version,
			}
		}

		result = append(result, schemaGenerationFromRow(row, refs))
	}

	return result, nil
}

func (s *PGDocStore) GetExemplars(
	ctx context.Context, generationID int64, known map[string]string,
) ([]ExemplarRecord, error) {
	rows, err := s.reader.GetSchemaGenerationExemplars(ctx, generationID)
	if err != nil {
		return nil, fmt.Errorf("get exemplars: %w", err)
	}

	var result []ExemplarRecord

	for _, row := range rows {
		// Skip exemplars the caller already knows about.
		if knownVersion, ok := known[row.Name]; ok && knownVersion == row.Version {
			continue
		}

		result = append(result, ExemplarRecord{
			Name:        row.Name,
			VersionHash: row.Version,
			DocType:     row.DocType,
			Document:    row.Document,
		})
	}

	return result, nil
}

func (s *PGDocStore) getSchemaGeneration(
	ctx context.Context, gen postgres.SchemaGeneration,
) (*SchemaGeneration, error) {
	schemas, err := s.reader.GetSchemaGenerationSchemas(ctx, gen.ID)
	if err != nil {
		return nil, fmt.Errorf("get generation schemas: %w", err)
	}

	refs := make([]SchemaReference, len(schemas))
	for i, sr := range schemas {
		refs[i] = SchemaReference{
			Name:    sr.Name,
			Version: sr.Version,
		}
	}

	g := schemaGenerationFromRow(gen, refs)

	return &g, nil
}

func (s *PGDocStore) GetActiveGeneration(
	ctx context.Context,
) (*SchemaGeneration, error) {
	gen, err := s.reader.GetActiveSchemaGeneration(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // nil means no active generation exists
	} else if err != nil {
		return nil, fmt.Errorf("get active generation: %w", err)
	}

	return s.getSchemaGeneration(ctx, gen)
}

func (s *PGDocStore) GetActiveGenerationID(
	ctx context.Context,
) (int64, error) {
	gen, err := s.reader.GetActiveSchemaGeneration(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	} else if err != nil {
		return 0, fmt.Errorf("get active generation: %w", err)
	}

	return gen.ID, nil
}

func (s *PGDocStore) GetPendingGeneration(
	ctx context.Context,
) (*SchemaGeneration, error) {
	gen, err := s.reader.GetPendingSchemaGeneration(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // nil means no pending generation exists
	} else if err != nil {
		return nil, fmt.Errorf("get pending generation: %w", err)
	}

	return s.getSchemaGeneration(ctx, gen)
}

func (s *PGDocStore) GetActiveGenerationSchemas(
	ctx context.Context,
) ([]*Schema, error) {
	rows, err := s.reader.GetActiveGenerationSchemas(ctx)
	if err != nil {
		return nil, fmt.Errorf("get active generation schemas: %w", err)
	}

	schemas := make([]*Schema, 0, len(rows))

	for _, row := range rows {
		var spec revisor.ConstraintSet

		err := json.Unmarshal(row.Spec, &spec)
		if err != nil {
			return nil, fmt.Errorf("unmarshal spec for %q: %w",
				row.Name, err)
		}

		schemas = append(schemas, &Schema{
			Name:          row.Name,
			Version:       row.Version,
			Specification: spec,
		})
	}

	return schemas, nil
}

func (s *PGDocStore) GetPendingGenerationSchemas(
	ctx context.Context,
) ([]*Schema, error) {
	rows, err := s.reader.GetPendingGenerationSchemas(ctx)
	if err != nil {
		return nil, fmt.Errorf("get pending generation schemas: %w", err)
	}

	schemas := make([]*Schema, 0, len(rows))

	for _, row := range rows {
		var spec revisor.ConstraintSet

		err := json.Unmarshal(row.Spec, &spec)
		if err != nil {
			return nil, fmt.Errorf("unmarshal spec for %q: %w",
				row.Name, err)
		}

		schemas = append(schemas, &Schema{
			Name:          row.Name,
			Version:       row.Version,
			Specification: spec,
		})
	}

	return schemas, nil
}

func (s *PGDocStore) RegisterMetricKind(
	ctx context.Context, name string, aggregation Aggregation,
) error {
	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.RegisterMetricKind(ctx, postgres.RegisterMetricKindParams{
			Name:        name,
			Aggregation: int16(aggregation),
		})
		if err != nil {
			return fmt.Errorf("failed to save to databaase: %w", err)
		}

		return nil
	})
}

func (s *PGDocStore) DeleteMetricKind(
	ctx context.Context, name string,
) error {
	err := s.reader.DeleteMetricKind(ctx, name)
	if err != nil {
		return fmt.Errorf("failed to delete metric kind: %w", err)
	}

	return nil
}

func (s *PGDocStore) GetMetricKind(
	ctx context.Context, name string,
) (*MetricKind, error) {
	kind, err := s.reader.GetMetricKind(ctx, name)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, StoreErrorf(
			ErrCodeNotFound, "metric kind not found")
	} else if err != nil {
		return nil, fmt.Errorf("failed to fetch metric kind: %w", err)
	}

	return &MetricKind{
		Name:        kind.Name,
		Aggregation: Aggregation(kind.Aggregation),
	}, nil
}

func (s *PGDocStore) GetMetricKinds(
	ctx context.Context,
) ([]*MetricKind, error) {
	rows, err := s.reader.GetMetricKinds(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch metric kinds: %w", err)
	}

	res := make([]*MetricKind, 0)

	for i := range rows {
		res = append(res, &MetricKind{
			Name:        rows[i].Name,
			Aggregation: Aggregation(rows[i].Aggregation),
		})
	}

	return res, nil
}

// GetMetrics implements MetricStore.
func (s *PGDocStore) GetMetrics(
	ctx context.Context, uuids []uuid.UUID, kinds []string,
) ([]Metric, error) {
	if len(kinds) == 0 {
		kinds = nil
	}

	rows, err := s.reader.GetMetrics(ctx, postgres.GetMetricsParams{
		UUID: uuids,
		Kind: kinds,
	})
	if err != nil {
		return nil, fmt.Errorf("read from db: %w", err)
	}

	var res []Metric

	for _, row := range rows {
		res = append(res, Metric{
			UUID:  row.UUID,
			Kind:  row.Kind,
			Label: row.Label,
			Value: row.Value,
		})
	}

	return res, nil
}

// RegisterMetric implements MetricStore.
func (s *PGDocStore) RegisterOrReplaceMetric(ctx context.Context, metric Metric) error {
	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.RegisterOrReplaceMetric(ctx, postgres.RegisterOrReplaceMetricParams{
			UUID:  metric.UUID,
			Kind:  metric.Kind,
			Label: metric.Label,
			Value: metric.Value,
		})

		switch {
		case pg.IsConstraintError(err, "metric_kind_fkey"):
			return StoreErrorf(ErrCodeNotFound, "metric kind not found")
		case pg.IsConstraintError(err, "metric_label_fkey"):
			return StoreErrorf(ErrCodeNotFound, "metric label not found")
		case pg.IsConstraintError(err, "metric_label_kind_match"):
			return StoreErrorf(ErrCodeNotFound, "label does not apply to kind")
		case pg.IsConstraintError(err, "metric_uuid_fkey"):
			return StoreErrorf(ErrCodeNotFound, "document uuid not found")
		case err != nil:
			return fmt.Errorf("failed to save to database: %w", err)
		}

		return nil
	})
}

// RegisterMetric implements MetricStore.
func (s *PGDocStore) RegisterOrIncrementMetric(ctx context.Context, metric Metric) error {
	return pg.WithTX(ctx, s.pool, func(tx pgx.Tx) error {
		q := postgres.New(tx)

		err := q.RegisterOrIncrementMetric(ctx, postgres.RegisterOrIncrementMetricParams{
			UUID:  metric.UUID,
			Kind:  metric.Kind,
			Label: metric.Label,
			Value: metric.Value,
		})

		switch {
		case pg.IsConstraintError(err, "metric_kind_fkey"):
			return StoreErrorf(ErrCodeNotFound, "metric kind not found")
		case pg.IsConstraintError(err, "metric_label_fkey"):
			return StoreErrorf(ErrCodeNotFound, "metric label not found")
		case pg.IsConstraintError(err, "metric_label_kind_match"):
			return StoreErrorf(ErrCodeNotFound, "label does not apply to kind")
		case pg.IsConstraintError(err, "metric_uuid_fkey"):
			return StoreErrorf(ErrCodeNotFound, "document uuid not found")
		case err != nil:
			return fmt.Errorf("failed to save to database: %w", err)
		}

		return nil
	})
}

func updateACL(
	ctx context.Context, q *postgres.Queries,
	docUUID uuid.UUID, updateACL []ACLEntry,
) error {
	// Batch ACL updates, ACLs with empty permissions are dropped
	// immediately.
	var acls []postgres.ACLUpdateParams

	for _, acl := range updateACL {
		if len(acl.Permissions) == 0 {
			err := q.DropACL(ctx, postgres.DropACLParams{
				UUID: docUUID,
				URI:  acl.URI,
			})
			if err != nil {
				return fmt.Errorf(
					"failed to drop entry for %q: %w",
					acl.URI, err)
			}

			continue
		}

		acls = append(acls, postgres.ACLUpdateParams{
			UUID:        docUUID,
			URI:         acl.URI,
			Permissions: acl.Permissions,
		})
	}

	if len(acls) > 0 {
		var errs []error

		q.ACLUpdate(ctx, acls).Exec(func(_ int, err error) {
			if err != nil {
				errs = append(errs, err)
			}
		})

		if len(errs) > 0 {
			return fmt.Errorf("failed to update entries: %w",
				errors.Join(errs...))
		}
	}

	return nil
}

type UpdatePrefligthInfo struct {
	Info        postgres.GetDocumentForUpdateRow
	Exists      bool
	Lock        Lock
	MainDoc     *uuid.UUID
	MainDocType string
	Language    string
	Timespans   []Timespan
	Labels      []string
}

// UpdatePreflight must always be called before any information related to a
// document is updated. mainDocUUID must be supplied if the update might be the
// creation of the first version of a meta document.
func (s *PGDocStore) UpdatePreflight(
	ctx context.Context, q *postgres.Queries,
	docUUID uuid.UUID, ifMatch int64, mainDocUUID *uuid.UUID,
) (*UpdatePrefligthInfo, error) {
	info, err := q.GetDocumentForUpdate(ctx, postgres.GetDocumentForUpdateParams{
		UUID: docUUID,
		Now:  pg.Time(time.Now()),
	})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf(
			"failed to get document information: %w", err)
	}

	exists := !errors.Is(err, pgx.ErrNoRows)
	currentVersion := info.CurrentVersion

	if info.SystemState.Valid {
		return nil, StoreErrorf(ErrCodeSystemLock,
			"the document is in a %q state and cannot be changed",
			info.SystemState.String)
	}

	switch ifMatch {
	case 0:
	case -1:
		if exists {
			return nil, StoreErrorf(ErrCodeOptimisticLock,
				"document already exists")
		}
	default:
		if currentVersion != ifMatch {
			return nil, StoreErrorf(ErrCodeOptimisticLock,
				"document version is %d, not %d as expected",
				info.CurrentVersion, ifMatch,
			)
		}
	}

	var mainDocType string

	if info.MainDoc.Valid {
		mainDocUUID = pg.ToUUIDPointer(info.MainDoc)
	}

	if mainDocUUID != nil {
		mainInfo, err := q.GetDocumentRow(ctx, *mainDocUUID)
		if err != nil {
			return nil, fmt.Errorf("get main document information: %w", err)
		}

		mainDocType = mainInfo.Type
	}

	return &UpdatePrefligthInfo{
		Info:        info,
		Exists:      exists,
		MainDoc:     pg.ToUUIDPointer(info.MainDoc),
		MainDocType: mainDocType,
		Language:    info.Language.String,
		Lock: Lock{
			URI:         info.LockUri.String,
			Token:       info.LockToken.String,
			Created:     info.LockCreated.Time,
			Expires:     info.LockExpires.Time,
			App:         info.LockApp.String,
			Comment:     info.LockComment.String,
			Exclusivity: LockExclusivity(info.LockExclusivity.String),
		},
	}, nil
}

func addEventToOutbox(
	ctx context.Context,
	tx postgres.DBTX,
	evt postgres.OutboxEvent,
) error {
	q := postgres.New(tx)

	id, err := q.AddEventToOutbox(ctx, evt)
	if err != nil {
		return fmt.Errorf("store event in outbox: %w", err)
	}

	_, err = q.UpdateDocumentUnarchivedCount(ctx,
		postgres.UpdateDocumentUnarchivedCountParams{
			UUID:  evt.UUID,
			Delta: 1,
		})
	if err != nil {
		return fmt.Errorf("update document archive counter: %w", err)
	}

	err = pg.Publish(ctx, tx, NotifyEventOutbox, id)
	if err != nil {
		return fmt.Errorf("send outbox notification: %w", err)
	}

	return nil
}
