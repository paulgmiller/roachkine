package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"k8s.io/apimachinery/pkg/util/wait"
)

var serverID int64
var watchID int64
var invalidWatchID int64 = clientv3.InvalidWatchID

// explicit interface check
var _ etcdserverpb.WatchServer = (*KVServerBridge)(nil)

func (s *KVServerBridge) Watch(ws etcdserverpb.Watch_WatchServer) error {
	id := atomic.AddInt64(&serverID, 1)
	w := watcher{
		id:       id,
		backend:  s.limited.backend,
		watches:  map[int64]func(){},
		progress: map[int64]chan<- int64{},
		backends: map[int64]Backend{},
		periodic: map[int64]bool{},
		domains:  map[int64]string{},
		server: &server{
			id:       id,
			ws:       ws,
			maxRev:   map[int64]*revAt{},
			interval: s.limited.notifyInterval,
		},
	}
	defer w.Close()

	logrus.Tracef("WATCH SERVER CREATE server=%d", w.id)

	go wait.PollUntilContextCancel(ws.Context(), s.limited.notifyInterval, false, func(ctx context.Context) (bool, error) {
		w.scopedProgress(ctx, false)
		return false, nil
	})

	for {
		msg, err := ws.Recv()
		if err != nil {
			return err
		}

		if cr := msg.GetCreateRequest(); cr != nil {
			w.Create(ws.Context(), cr)
		}
		if cr := msg.GetCancelRequest(); cr != nil {
			logrus.Tracef("WATCH CANCEL REQ server=%d, id=%d", w.id, cr.WatchId)
			w.Cancel(cr.WatchId, 0, 0, nil)
		}
		if pr := msg.GetProgressRequest(); pr != nil {
			w.scopedProgress(ws.Context(), true)
		}
	}
}

// server wraps the raw WatchServer with a mutex preventing
// concurrent calls to Send. WatchServer.Send calls StreamServer.SendMsg
// which is not safe to call concurrently from different goroutines.
// server also ensures that the current revision never goes backwards,
// which could otherwise happen due to races between the event watch loop
// and watch progress notifications.
type server struct {
	sync.RWMutex

	id       int64
	ws       etcdserverpb.Watch_WatchServer
	maxRev   map[int64]*revAt
	interval time.Duration
}

type revAt struct {
	r int64
	t time.Time
}

func (s *server) Send(watchId, revision, compactRevision int64, events []*mvccpb.Event, created, canceled bool, cancelReason string) error {
	return s.send(watchId, revision, compactRevision, events, created, canceled, cancelReason, false)
}

func (s *server) send(watchId, revision, compactRevision int64, events []*mvccpb.Event, created, canceled bool, cancelReason string, forceProgress bool) error {
	s.Lock()
	defer s.Unlock()
	now := time.Now()
	if watchId != invalidWatchID && created {
		// Watch created, start tracking
		s.maxRev[watchId] = &revAt{t: now}
	} else if watchId != invalidWatchID && canceled {
		// Watch deleted, stop tracking
		delete(s.maxRev, watchId)
	} else {
		hasEvents := len(events) > 0
		// Track max revisions
		for id, rev := range s.maxRev {
			if watchId == invalidWatchID || watchId == id {
				if revision > rev.r {
					// Record new max revision
					rev.r = revision
				} else if hasEvents {
					// Only progress notifications should ever re-send an already-seen revision; if we try to
					// send events with an old revision the apiserver watch cache will ignore the event and
					// become permanently desynced. Even if we return an error here and close the watch, the
					// watcher will resume AFTER the already-seen revision, and remain desynced.
					logrus.Fatalf("WATCH SEND EVENTS FOR PAST REVISION server=%d id=%d, events=%d, revision=%d, maxRevision=%d", s.id, watchId, len(events), revision, rev.r)
				}
			}
		}
		// Track last send time
		if watchId == invalidWatchID {
			for _, rev := range s.maxRev {
				rev.t = now
			}
		} else if rev, ok := s.maxRev[watchId]; ok {
			if !hasEvents && !forceProgress && now.Sub(rev.t) < s.interval {
				// watch will call Send even if all events have been filtered out, so that this function
				// can track max seen revisions to determine if a watch is synced or not. This does mean
				// that there is no way to tell the difference between a directed notification, and all
				// events having been filtered out due to not matching the key. Handle this by
				// surpressing send of directed progress reports if the progress report interval has not
				// elapsed since the last send.
				return nil
			}
			rev.t = now
		}
	}
	if logrus.IsLevelEnabled(logrus.TraceLevel) {
		keys := make([]string, len(events))
		for i, event := range events {
			keys[i] = fmt.Sprintf("%s@%d", event.Kv.Key, event.Kv.ModRevision)
		}
		logrus.Tracef("WATCH SEND server=%d id=%d, revision=%d, events=%d, keys=%s", s.id, watchId, revision, len(events), keys)
	}
	return s.ws.Send(&etcdserverpb.WatchResponse{
		Header:          &etcdserverpb.ResponseHeader{Revision: revision},
		WatchId:         watchId,
		Events:          events,
		Created:         created,
		Canceled:        canceled,
		CancelReason:    cancelReason,
		CompactRevision: compactRevision,
	})
}

// maxRevision returns the max revision sent to the selected watch, or any
// watch if passed invalidWatchID. If no watches are present or the provided
// ID is invalid, this returns 0.
func (s *server) maxRevision(watchId int64) int64 {
	s.RLock()
	defer s.RUnlock()
	var maxRev int64
	if watchId == invalidWatchID {
		for _, rev := range s.maxRev {
			if maxRev < rev.r {
				maxRev = rev.r
			}
		}
		return maxRev
	}
	if rev, ok := s.maxRev[watchId]; ok {
		maxRev = rev.r
	}
	return maxRev
}

// watcher holds state for a single Watch StreamServer
// Each StreamServer may have multiple watches over different keys; each watch has a globally unique ID
// Individual watches may (at time of creation) opt in to receving periodic progress notifications,
// which send a message with a header containing the current revision, but no events.
type watcher struct {
	sync.RWMutex

	id       int64
	wg       sync.WaitGroup
	backend  Backend
	server   *server
	watches  map[int64]func()
	progress map[int64]chan<- int64
	backends map[int64]Backend
	periodic map[int64]bool
	domains  map[int64]string
}

func (w *watcher) Create(ctx context.Context, r *etcdserverpb.WatchCreateRequest) {
	if r.WatchId != clientv3.AutoWatchID {
		logrus.Warnf("WATCH CREATE server=%d, id=%d rejecting request with client-provided id", w.id, r.WatchId)
		w.CancelEarly(ctx, ErrInvalidWatch)
		return
	}

	if r.StartRevision < 0 {
		logrus.Warnf("WATCH CREATE server=%d rejecting request with negative StartRevision=%d", w.id, r.StartRevision)
		w.CancelEarly(ctx, ErrCompacted)
		return
	}
	backend, domain, err := w.backend.Scope(ctx, string(r.Key), string(r.RangeEnd))
	if err != nil {
		w.CancelEarly(ctx, err)
		return
	}

	// NOTE: this lock is not released until watch() sends the created response,
	// to ensure that create responses are not sent out of order.
	w.Lock()

	ctx, cancel := context.WithCancel(ctx)

	id := atomic.AddInt64(&watchID, 1)
	w.watches[id] = cancel
	w.backends[id] = backend
	w.periodic[id] = r.ProgressNotify
	w.domains[id] = domain

	// redirect apiserver watches to the substitute compact revision key
	// response is fixed up in toKV()
	if bytes.Equal(r.Key, compactRevKey) {
		r.Key = compactRevAPI
	}

	key := string(r.Key)
	end := string(r.RangeEnd)
	startRevision := r.StartRevision
	if key == "\x00" && end == "\x00" {
		key = ""
		end = ""
	}

	progressCh := make(chan int64)
	w.progress[id] = progressCh

	logrus.Tracef("WATCH CREATE server=%d, id=%d, key=%s, end=%s, revision=%d, progressNotify=%v, watchCount=%d", w.id, id, key, end, startRevision, r.ProgressNotify, len(w.watches))

	w.wg.Add(1)
	go w.watch(ctx, backend, key, end, id, startRevision, progressCh, r.ProgressNotify)
}

func (w *watcher) watch(ctx context.Context, backend Backend, key, end string, id, startRevision int64, progressCh chan int64, progressNotify bool) {
	defer logrus.Tracef("WATCH CLOSE server=%d, id=%d, key=%s, end=%s", w.id, id, key, end)
	defer w.wg.Done()

	wr := backend.Watch(ctx, startRevision)
	err := w.server.Send(id, wr.CurrentRevision, 0, nil, true, false, "")

	// NOTE: this releases a lock taken in Create() that ensures that create
	// requests and responses are processed sequentially.
	w.Unlock()

	if err != nil {
		w.Cancel(id, 0, 0, err)
		return
	}

	// If the watch result has a non-zero CompactRevision, then the watch request failed due to
	// the requested start revision having been compacted.  Pass the current and and compact
	// revision to the client via the cancel response, along with the correct error message.
	if wr.CompactRevision != 0 {
		w.Cancel(id, wr.CurrentRevision, wr.CompactRevision, ErrCompacted)
		return
	}

	outer := true
	for outer {
		var revision int64
		var batch EventBatch
		forceProgress := false

		// Block on initial read from events or progress channel
		select {
		case batch = <-wr.Eventc:
			// got events; read additional queued events from the channel and add to batch
			inner := true
			for inner {
				select {
				case b, ok := <-wr.Eventc:
					batch.Events = append(batch.Events, b.Events...)
					if batch.CurrentRev < b.CurrentRev {
						batch.CurrentRev = b.CurrentRev
					}
					if !ok {
						// channel was closed, break out of both loops
						inner = false
						outer = false
					}
				default:
					inner = false
				}
			}
			// get max revision from collected events
			revision = batch.CurrentRev
		case progressRev, ok := <-progressCh:
			if !ok {
				return
			}
			// have been requested to send progress with no events
			revision = progressRev
			forceProgress = true
		case <-ctx.Done():
			return
		}

		// send response - note that there are no events if this is a progress notification.
		// only send with no events if the watcher has requested progress notifications.
		events := toEvents(key, end, startRevision, batch)
		if forceProgress && revision < w.server.maxRevision(id) {
			continue
		}
		if !progressNotify && !forceProgress && len(events) == 0 {

			w.server.Lock()
			if tracked := w.server.maxRev[id]; tracked != nil && revision > tracked.r {
				tracked.r = revision
			}
			w.server.Unlock()
		} else {
			if err := w.server.send(id, revision, 0, events, false, false, "", forceProgress); err != nil {
				w.Cancel(id, 0, 0, err)
			}
		}
	}

	select {
	case err := <-wr.Errorc:
		compact := int64(0)
		if errors.Is(err, ErrCompacted) {
			compact = max(int64(1), startRevision)
		}
		w.Cancel(id, 0, compact, err)
	default:
		w.Cancel(id, 0, 0, nil)
	}
}

func toEvents(key, end string, revision int64, batch EventBatch) []*mvccpb.Event {
	var ret []*mvccpb.Event
	for _, e := range batch.Events {
		if e.InRange(key, end) && e.KV.ModRevision >= revision {
			ret = append(ret, toEvent(e))
		}
	}
	return ret
}

func toEvent(event *Event) *mvccpb.Event {
	e := &mvccpb.Event{Kv: toKV(event.KV)}
	if !event.Create {
		e.PrevKv = toKV(event.PrevKV)
	}
	if event.Delete {
		e.Type = mvccpb.DELETE
	} else {
		e.Type = mvccpb.PUT
	}
	return e
}

func (w *watcher) removeWatch(watchID int64) bool {
	w.Lock()
	defer w.Unlock()
	delete(w.backends, watchID)
	delete(w.periodic, watchID)
	delete(w.domains, watchID)
	if progressCh, ok := w.progress[watchID]; ok {
		close(progressCh)
		delete(w.progress, watchID)
	}
	if cancel, ok := w.watches[watchID]; ok {
		cancel()
		delete(w.watches, watchID)
		return true
	}
	return false
}

func (w *watcher) CancelEarly(ctx context.Context, earlyErr error) {
	rev, err := w.backend.CurrentRevision(ctx)
	if err != nil {
		logrus.Warnf("Failed to get current revision for early watch cancel: %v", err)
		return
	}

	err = w.server.Send(invalidWatchID, rev, 0, nil, true, true, earlyErr.Error())

	if err != nil && !clientv3.IsConnCanceled(err) {
		logrus.Errorf("WATCH Failed to send early cancel response for server=%d: %v", w.id, err)
	}
}

func (w *watcher) Cancel(watchID, revision, compactRev int64, err error) {
	// do not send WatchResponse for unknown watch ID
	if !w.removeWatch(watchID) {
		return
	}

	reason := ""
	if err != nil {
		reason = err.Error()
	}
	logrus.Tracef("WATCH CANCEL server=%d, id=%d, reason=%s, compactRev=%d", w.id, watchID, reason, compactRev)

	serr := w.server.Send(watchID, revision, compactRev, nil, false, true, reason)
	if serr != nil && err != nil && !clientv3.IsConnCanceled(serr) {
		logrus.Errorf("WATCH Failed to send cancel response for server=%d, id=%d: %v", w.id, watchID, serr)
	}
}

func (w *watcher) Close() {
	logrus.Tracef("WATCH SERVER CLOSE server=%d", w.id)
	w.Lock()
	for id, progressCh := range w.progress {
		close(progressCh)
		delete(w.progress, id)
	}
	for id, cancel := range w.watches {
		cancel()
		delete(w.watches, id)
	}
	w.Unlock()
	w.wg.Wait()
}

// A directed response is essential: a broadcast revision would advance every
// watch on the stream, including watches in unrelated revision domains.
func (w *watcher) scopedProgress(ctx context.Context, requested bool) {
	w.RLock()
	defer w.RUnlock()
	type revisionResult struct {
		rev int64
		err error
	}
	revisions := map[string]revisionResult{}
	for id, ch := range w.progress {
		if !requested && !w.periodic[id] {
			continue
		}
		result, ok := revisions[w.domains[id]]
		if !ok {
			result.rev, result.err = w.backends[id].CurrentRevision(ctx)
			revisions[w.domains[id]] = result
		}
		rev, err := result.rev, result.err
		if err == nil && w.server.maxRevision(id) == rev {
			select {
			case ch <- rev:
			default:
			}
		}
	}
}
