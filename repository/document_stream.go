package repository

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/ttab/elephantine"
	"github.com/ttab/newsdoc"
	"golang.org/x/sync/errgroup"
)

type DocumentStreamData struct {
	Events          []Event
	DocumentVersion int64
	LastEvent       int64
	Document        newsdoc.Document
	Meta            DocumentMeta
}

type DocumentStreamItem struct {
	Event     Event
	Timespans []Timespan
	Data      *DocumentStreamData
}

// DocumentStreamHandlerFunc handles entries in the document stream. A handler
// should never block as handlers are processed serially.
type DocumentStreamHandlerFunc func(items []DocumentStreamItem)

// docStreamBuf is a fixed-capacity circular buffer of DocumentStreamItems. The
// capacity is set at construction via newDocStreamBuf.
type docStreamBuf struct {
	items []DocumentStreamItem
	head  int
	len   int
	// floor is the ID of the newest event that the buffer cannot account
	// for: the last item it evicted, or the stream position it started
	// at. Every event after the floor that reached the stream is in the
	// buffer. Comparing with the oldest item instead would be wrong both
	// ways: event IDs in the buffer have gaps, as restore events never
	// reach it, and an empty buffer has no oldest item at all.
	floor int64
}

func newDocStreamBuf(size int, floor int64) docStreamBuf {
	return docStreamBuf{
		items: make([]DocumentStreamItem, size),
		floor: floor,
	}
}

// put appends an item to the buffer, overwriting the oldest when full.
func (b *docStreamBuf) put(item DocumentStreamItem) {
	size := len(b.items)

	// When the buffer is full head points at the oldest item, which is
	// about to be evicted.
	if b.len == size {
		b.floor = b.items[b.head].Event.ID
	}

	b.items[b.head] = item
	b.head = (b.head + 1) % size

	if b.len < size {
		b.len++
	}
}

// itemsAfter returns the items with an Event.ID greater than after, at most
// limit of them unless limit is zero. Returns (nil, false) if events after
// after may have been evicted from the buffer.
func (b *docStreamBuf) itemsAfter(
	after int64, limit int,
) ([]DocumentStreamItem, bool) {
	if after < b.floor {
		return nil, false
	}

	size := len(b.items)

	// Start is the index of the oldest item.
	start := (b.head - b.len + size) % size

	var result []DocumentStreamItem

	for i := range b.len {
		idx := (start + i) % size

		if b.items[idx].Event.ID <= after {
			continue
		}

		result = append(result, b.items[idx])

		if limit > 0 && len(result) == limit {
			break
		}
	}

	return result, true
}

func NewDocumentStream(
	ctx context.Context,
	log *slog.Logger,
	registerer prometheus.Registerer,
	store DocStore,
	bufferSize int,
) (*DocumentStream, error) {
	if bufferSize <= 0 {
		return nil, fmt.Errorf(
			"buffer size must be positive, got %d", bufferSize)
	}

	// Buffer of one to make sure that we always run another iteration of
	// log consume if we get one or more events during processing.
	ch := make(chan int64, 1)

	store.OnEventlog(ctx, ch)

	// The stream starts at the head of the eventlog. Reading the head
	// after subscribing to notifications means that no event can fall
	// between the two.
	startCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	lastID, err := store.GetLastEventID(startCtx)
	if err != nil && !IsStoreErrorCode(err, ErrCodeNotFound) {
		return nil, fmt.Errorf("read the eventlog head: %w", err)
	}

	s := DocumentStream{
		ctx:       ctx,
		log:       log,
		consumers: make(map[int64]DocumentStreamHandlerFunc),
		buf:       newDocStreamBuf(bufferSize, lastID),
		position:  lastID,
		wake:      make(chan struct{}),
		lastID:    lastID,
		eventChan: ch,
		store:     store,
	}

	prom := elephantine.NewMetricsHelper(registerer)

	prom.CounterVec(&s.mEmitEvents, prometheus.CounterOpts{
		Name: "repository_docstream_emit_total",
		Help: "Docstream emit attempts ('start') and their outcomes " +
			"('ok'/'error'); errors mean subscribers are not receiving " +
			"document updates.",
	}, []string{metricLabelStatus})

	prom.Gauge(&s.mPosition, prometheus.GaugeOpts{
		Name: "repository_docstream_position",
		Help: "Eventlog position the docstream has fanned out to " +
			"subscribers; a position that stops advancing while documents " +
			"are updated means streaming has stalled.",
	})

	prom.Gauge(&s.mSubscribers, prometheus.GaugeOpts{
		Name: "repository_docstream_subscribers",
		Help: "Number of currently connected docstream subscribers.",
	})

	err = prom.Err()
	if err != nil {
		return nil, fmt.Errorf("register metrics: %w", err)
	}

	s.mPosition.Set(float64(lastID))

	go s.handleEvents()

	return &s, nil
}

type DocumentStream struct {
	ctx context.Context
	log *slog.Logger
	m   sync.RWMutex
	// emitMu serializes emitEvents with Subscribe/SubscribeFrom so that
	// subscriptions cannot be registered while events are being loaded.
	// This prevents consumers from either missing in-flight events or
	// receiving events that predate their subscription.
	emitMu    sync.Mutex
	serial    int64
	consumers map[int64]DocumentStreamHandlerFunc
	buf       docStreamBuf
	// position is the ID of the last event the stream has read, guarded
	// by m. It can be past the newest buffered item, as restore events
	// are read but not buffered.
	position int64
	// wake is closed and replaced, under m, whenever position advances.
	wake chan struct{}

	mEmitEvents  *prometheus.CounterVec
	mPosition    prometheus.Gauge
	mSubscribers prometheus.Gauge

	// No mutex needed for these as they're only touched from the event
	// handling loop.
	lastID    int64
	eventChan chan int64
	store     DocStore
}

func (s *DocumentStream) handleEvents() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.eventChan:
			s.emitMu.Lock()

			err := elephantine.CallWithRecover(s.ctx,
				s.emitEvents)
			if err != nil {
				s.log.Error("failed to emit document stream items",
					elephantine.LogKeyError, err)
			}

			s.emitMu.Unlock()
		}
	}
}

// docStreamBatchSize is the number of events the document stream reads from the
// eventlog at a time.
const docStreamBatchSize = 50

// emitEvents reads a batch of events after lastID, buffers them and fans them
// out to the consumers. A full batch means that there can be more events
// waiting, so it queues another run rather than waiting for the next
// notification, which may be long in coming after a burst of writes. Each run
// releases emitMu in between, so that subscribers aren't held up for the whole
// catch-up.
func (s *DocumentStream) emitEvents(ctx context.Context) (outErr error) {
	s.mEmitEvents.WithLabelValues("start").Inc()

	defer func() {
		if outErr != nil {
			s.mEmitEvents.WithLabelValues("error").Inc()

			return
		}

		s.mEmitEvents.WithLabelValues("ok").Inc()
	}()

	// Set a generous timeout, really shouldn't be anywhere close to being
	// this slow.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)

	defer cancel()

	events, err := s.store.GetEventlog(ctx, s.lastID, docStreamBatchSize)
	if err != nil {
		return fmt.Errorf("fetch eventlog after %d: %w", s.lastID, err)
	}

	if len(events) == 0 {
		return nil
	}

	if len(events) == docStreamBatchSize {
		select {
		case s.eventChan <- events[len(events)-1].ID:
		default:
		}
	}

	// The position moves past every event that was read, including the
	// restore events that are dropped below. Leaving it at the last
	// emitted event would make a batch of nothing but restore events be
	// read again on every notification, forever.
	lastRead := events[len(events)-1].ID

	items, err := loadDocumentStreamItems(ctx, s.store, events)
	if err != nil {
		return err
	}

	s.m.Lock()

	for i := range items {
		s.buf.put(items[i])
	}

	s.lastID = lastRead
	s.position = lastRead

	s.mPosition.Set(float64(lastRead))

	if len(items) > 0 {
		for _, h := range s.consumers {
			h(items)
		}
	}

	close(s.wake)
	s.wake = make(chan struct{})

	s.m.Unlock()

	return nil
}

// loadDocumentStreamItems drops the events generated during restores and
// enriches the rest with the latest version and meta of their documents.
func loadDocumentStreamItems(
	ctx context.Context, store DocStore, events []Event,
) ([]DocumentStreamItem, error) {
	// Ignore events generated during restores.
	events = slices.DeleteFunc(slices.Clone(events), func(e Event) bool {
		return e.SystemState == SystemStateRestoring
	})

	if len(events) == 0 {
		return nil, nil
	}

	data := make(map[uuid.UUID]*DocumentStreamData)

	for _, evt := range events {
		item, ok := data[evt.UUID]
		if !ok {
			item = &DocumentStreamData{}
			data[evt.UUID] = item
		}

		item.Events = append(item.Events, evt)
		item.LastEvent = evt.ID
	}

	docIDs := slices.Collect(maps.Keys(data))

	var bulkGet []BulkGetReference

	for docUUID := range data {
		// We always fetch the latest version of the document.
		bulkGet = append(bulkGet, BulkGetReference{
			UUID: docUUID,
		})
	}

	grp, gCtx := errgroup.WithContext(ctx)

	grp.Go(func() error {
		metaInfo, err := store.BulkGetDocumentMeta(gCtx, docIDs)
		if err != nil {
			return fmt.Errorf("get meta information for events: %w", err)
		}

		for docUUID, item := range data {
			meta := metaInfo[docUUID]

			if meta != nil {
				item.Meta = *meta
			}
		}

		return nil
	})

	grp.Go(func() error {
		docRes, err := store.BulkGetDocuments(gCtx, bulkGet)
		if err != nil {
			return fmt.Errorf("get documents for events: %w", err)
		}

		for _, docItem := range docRes {
			item, ok := data[docItem.UUID]
			if !ok {
				continue
			}

			item.Document = docItem.Document
			item.DocumentVersion = docItem.Version
		}

		return nil
	})

	err := grp.Wait()
	if err != nil {
		return nil, fmt.Errorf("load data: %w", err)
	}

	items := make([]DocumentStreamItem, 0, len(events))

	for _, evt := range events {
		items = append(items, DocumentStreamItem{
			Event:     evt,
			Timespans: TimespansFromTuples(evt.Timespans),
			Data:      data[evt.UUID],
		})
	}

	return items, nil
}

// ItemsAfter returns the buffered items after the given event ID, at most limit
// of them, together with the position they bring a reader to and a channel that
// is closed when the stream's position next advances. The position is that of
// the last returned item when the result was cut short by the limit, and
// otherwise the stream's own, which can be past the last item as restore events
// are not buffered. Returns ok false if events after after may have left the
// buffer, in which case the reader has to go to the eventlog.
func (s *DocumentStream) ItemsAfter(
	after int64, limit int,
) (_ []DocumentStreamItem, position int64, wake <-chan struct{}, ok bool) {
	s.m.RLock()
	defer s.m.RUnlock()

	items, ok := s.buf.itemsAfter(after, limit)
	if !ok {
		return nil, 0, s.wake, false
	}

	position = s.position

	if limit > 0 && len(items) == limit {
		position = items[len(items)-1].Event.ID
	}

	return items, position, s.wake, true
}

// Subscribe registers a handler for new document stream items. The handler
// will be automatically unregistered when ctx or the stream context is
// cancelled.
func (s *DocumentStream) Subscribe(
	ctx context.Context, handler DocumentStreamHandlerFunc,
) {
	s.emitMu.Lock()
	defer s.emitMu.Unlock()

	s.m.Lock()

	s.serial++

	id := s.serial

	s.consumers[id] = handler
	s.mSubscribers.Set(float64(len(s.consumers)))

	s.m.Unlock()

	go s.unsubscribeOnCancel(ctx, id)
}

// SubscribeFrom replays buffered items with Event.ID > after to replayHandler,
// then registers liveHandler for subsequent live events. The replay is
// delivered synchronously under the emit lock before liveHandler is registered,
// so no live event can precede or interleave with the replay. This lets callers
// treat the replay (a bounded catch-up) and the live stream differently, e.g.
// exempt the replay from rate limiting. Returns false without subscribing if
// events after the requested position may have left the buffer. liveHandler is
// automatically unregistered when ctx or the stream context is cancelled.
func (s *DocumentStream) SubscribeFrom(
	ctx context.Context, after int64,
	replayHandler, liveHandler DocumentStreamHandlerFunc,
) bool {
	s.emitMu.Lock()
	defer s.emitMu.Unlock()

	s.m.Lock()

	replay, ok := s.buf.itemsAfter(after, 0)
	if !ok {
		s.m.Unlock()

		return false
	}

	if len(replay) > 0 {
		replayHandler(replay)
	}

	s.serial++

	id := s.serial

	s.consumers[id] = liveHandler
	s.mSubscribers.Set(float64(len(s.consumers)))

	s.m.Unlock()

	go s.unsubscribeOnCancel(ctx, id)

	return true
}

func (s *DocumentStream) unsubscribeOnCancel(ctx context.Context, id int64) {
	select {
	case <-ctx.Done():
	case <-s.ctx.Done():
	}

	s.m.Lock()

	delete(s.consumers, id)
	s.mSubscribers.Set(float64(len(s.consumers)))

	s.m.Unlock()
}
