package server

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/k3s-io/kine/pkg/savescum"
	"github.com/k3s-io/kine/pkg/util"
	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

var watchID int64

// explicit interface check
var _ etcdserverpb.WatchServer = (*KVServerBridge)(nil)

// getProgressReportInterval returns the configured progress report interval, with some jitter
func (s *KVServerBridge) getProgressReportInterval() time.Duration {
	// add rand(1/10*notifyInterval) as jitter so that kine will not
	// send progress notifications to watchers at the same time even when watchers
	// are created at the same time.
	jitter := time.Duration(rand.Int63n(int64(s.limited.notifyInterval) / 10))
	return s.limited.notifyInterval + jitter
}

func (s *KVServerBridge) Watch(ws etcdserverpb.Watch_WatchServer) error {
	w := watcher{
		server:  ws,
		backend: s.limited.backend,
		watches: map[int64]func(){},
	}
	defer w.Close()

	logrus.Tracef("WATCH SERVER CREATE")

	go util.PollWithContext(ws.Context(), s.getProgressReportInterval(), w.ProgressIfSynced)

	for {
		msg, err := ws.Recv()
		if err != nil {
			return err
		}

		if cr := msg.GetCreateRequest(); cr != nil {
			savescum.Cov("kine_watch_create")
			w.Start(ws.Context(), cr)
		}
		if cr := msg.GetCancelRequest(); cr != nil {
			savescum.Cov("kine_watch_cancel")
			logrus.Tracef("WATCH CANCEL REQ id=%d", cr.WatchId)
			w.Cancel(cr.WatchId, 0, 0, nil)
		}
		if pr := msg.GetProgressRequest(); pr != nil {
			savescum.Cov("kine_watch_progress_req")
			w.Progress(ws.Context())
		}
	}
}

type watcher struct {
	sync.RWMutex

	sendMu  sync.Mutex
	wg      sync.WaitGroup
	backend Backend
	server  etcdserverpb.Watch_WatchServer
	watches map[int64]func()
}

func (w *watcher) send(resp *etcdserverpb.WatchResponse) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	return w.server.Send(resp)
}

func (w *watcher) Start(ctx context.Context, r *etcdserverpb.WatchCreateRequest) {
	if r.WatchId != clientv3.AutoWatchID {
		logrus.Warnf("WATCH START id=%d ignoring request with client-provided id", r.WatchId)
		return
	}

	if r.StartRevision < 0 {
		id := atomic.AddInt64(&watchID, 1)
		_ = w.send(&etcdserverpb.WatchResponse{
			Header:       &etcdserverpb.ResponseHeader{},
			Created:      true,
			Canceled:     true,
			CancelReason: "etcdserver: mvcc: required revision is negative",
			WatchId:      id,
		})
		return
	}

	w.Lock()
	defer w.Unlock()

	ctx, cancel := context.WithCancel(ctx)

	id := atomic.AddInt64(&watchID, 1)
	w.watches[id] = cancel
	w.wg.Add(1)

	key := string(r.Key)
	startRevision := r.StartRevision
	progressNotify := r.ProgressNotify

	// redirect apiserver watches to the substitute compact revision key
	if key == compactRevKey {
		key = compactRevAPI
	}

	logrus.Tracef("WATCH START id=%d, key=%s, revision=%d, progressNotify=%v, watchCount=%d", id, key, startRevision, progressNotify, len(w.watches))

	go func() {
		defer w.wg.Done()
		if err := w.send(&etcdserverpb.WatchResponse{
			Header:  &etcdserverpb.ResponseHeader{},
			Created: true,
			WatchId: id,
		}); err != nil {
			w.Cancel(id, 0, 0, err)
			return
		}

		wr := w.backend.Watch(ctx, key, startRevision)

		// If the watch result has a non-zero CompactRevision, then the watch request failed due to
		// the requested start revision having been compacted. Pass the current and compact
		// revision to the client via the cancel response, along with the correct error message.
		if wr.CompactRevision != 0 {
			w.Cancel(id, wr.CurrentRevision, wr.CompactRevision, ErrCompacted)
			return
		}

		trace := logrus.IsLevelEnabled(logrus.TraceLevel)
		var lastSentRev int64
		outer := true
		for outer {
			var reads int
			var batch []*Event

			// Block on initial read from events channel (carries both KV events and in-band
			// FIFO progress markers so progress notifications never overtake undelivered events).
			e, ok := <-wr.Events
			if !ok {
				break
			}
			reads++
			batch = append(batch, e...)
			inner := true
			for inner {
				select {
				case next, ok := <-wr.Events:
					reads++
					batch = append(batch, next...)
					if !ok {
						inner = false
						outer = false
					}
				default:
					inner = false
				}
			}

			var realEvents []*Event
			var pendingProgress int64

			flushEvents := func() bool {
				if len(realEvents) == 0 {
					return true
				}
				revision := realEvents[len(realEvents)-1].KV.ModRevision
				if trace {
					for _, event := range realEvents {
						logrus.Tracef("WATCH READ id=%d, key=%s, revision=%d", id, event.KV.Key, event.KV.ModRevision)
					}
				}
				if revision >= startRevision {
					resp := &etcdserverpb.WatchResponse{
						Header:  txnHeader(revision),
						WatchId: id,
						Events:  toEvents(realEvents...),
					}
					logrus.Tracef("WATCH SEND id=%d, key=%s, revision=%d, events=%d, size=%d, reads=%d", id, key, revision, len(resp.Events), resp.Size(), reads)
					if err := w.send(resp); err != nil {
						w.Cancel(id, 0, 0, err)
						return false
					}
					if revision > lastSentRev {
						lastSentRev = revision
					}
				}
				realEvents = nil
				return true
			}

			sendFailed := false
			for _, ev := range batch {
				if ev == nil || ev.KV == nil {
					continue
				}
				if ev.Progress {
					// Flush any preceding real events strictly before recording/emitting progress.
					if !flushEvents() {
						sendFailed = true
						outer = false
						break
					}
					if ev.KV.ModRevision > pendingProgress {
						pendingProgress = ev.KV.ModRevision
					}
					continue
				}
				if startRevision > 0 && ev.KV.ModRevision < startRevision {
					continue
				}
				// If a progress marker preceded a real event in the same drained batch,
				// only emit progress if it is strictly below the new event's revision.
				if pendingProgress > 0 && progressNotify && pendingProgress >= lastSentRev && pendingProgress < ev.KV.ModRevision {
					resp := &etcdserverpb.WatchResponse{
						Header:  txnHeader(pendingProgress),
						WatchId: id,
					}
					if err := w.send(resp); err != nil {
						w.Cancel(id, 0, 0, err)
						sendFailed = true
						outer = false
						break
					}
					lastSentRev = pendingProgress
				}
				pendingProgress = 0
				realEvents = append(realEvents, ev)
			}

			if sendFailed {
				break
			}
			if !flushEvents() {
				break
			}
			if pendingProgress > 0 && progressNotify && pendingProgress >= lastSentRev {
				resp := &etcdserverpb.WatchResponse{
					Header:  txnHeader(pendingProgress),
					WatchId: id,
				}
				logrus.Tracef("WATCH SEND PROGRESS id=%d, key=%s, revision=%d", id, key, pendingProgress)
				if err := w.send(resp); err != nil {
					w.Cancel(id, 0, 0, err)
					break
				}
				lastSentRev = pendingProgress
			}
		}

		select {
		case err := <-wr.Errorc:
			w.Cancel(id, 0, 0, err)
		default:
			w.Cancel(id, 0, 0, nil)
		}
		logrus.Tracef("WATCH CLOSE id=%d, key=%s", id, key)
	}()
}

func toEvents(events ...*Event) []*mvccpb.Event {
	ret := make([]*mvccpb.Event, 0, len(events))
	for _, e := range events {
		ret = append(ret, toEvent(e))
	}
	return ret
}

func toEvent(event *Event) *mvccpb.Event {
	e := &mvccpb.Event{
		Kv:     toKV(event.KV),
		PrevKv: toKV(event.PrevKV),
	}
	if event.Delete {
		e.Type = mvccpb.DELETE
	} else {
		e.Type = mvccpb.PUT
	}

	return e
}

func (w *watcher) Cancel(watchID, revision, compactRev int64, err error) {
	w.Lock()
	cancel, existed := w.watches[watchID]
	if existed {
		cancel()
		delete(w.watches, watchID)
	}
	w.Unlock()

	if !existed {
		return
	}

	reason := ""
	if err != nil {
		reason = err.Error()
	}
	logrus.Tracef("WATCH CANCEL id=%d, reason=%s, compactRev=%d", watchID, reason, compactRev)

	serr := w.send(&etcdserverpb.WatchResponse{
		Header:          txnHeader(revision),
		Canceled:        true,
		CancelReason:    reason,
		WatchId:         watchID,
		CompactRevision: compactRev,
	})
	if serr != nil && err != nil && !clientv3.IsConnCanceled(serr) {
		logrus.Errorf("WATCH Failed to send cancel response for watchID %d: %v", watchID, serr)
	}
}

func (w *watcher) Close() {
	logrus.Tracef("WATCH SERVER CLOSE")
	w.Lock()
	for id, cancel := range w.watches {
		cancel()
		delete(w.watches, id)
	}
	w.Unlock()
	w.wg.Wait()
}

// Progress requests an in-band progress report from the backend poller so progress
// notifications never overtake undelivered watch events.
func (w *watcher) Progress(ctx context.Context) {
	logrus.Tracef("WATCH REQUEST PROGRESS")
	if pr, ok := w.backend.(ProgressRequester); ok {
		pr.RequestProgress(ctx)
	}
}

// ProgressIfSynced requests a periodic in-band progress report from the backend poller.
func (w *watcher) ProgressIfSynced(ctx context.Context) (bool, error) {
	logrus.Tracef("WATCH PROGRESS TICK")
	if pr, ok := w.backend.(ProgressRequester); ok {
		pr.RequestProgress(ctx)
	}
	return false, nil
}
