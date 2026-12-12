package wecom

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

const (
	wsProgressDelay     = 3 * time.Second
	wsProgressInterval  = 7 * time.Second
	wsProgressHeartbeat = 15 * time.Second
	wsProgressLifetime  = 9*time.Minute + 30*time.Second
	wsStreamMaxBytes    = 20480
)

// Drop low-priority edits under load. All members share the chat budget.
// Reserve headroom for final answers, questions, files and queue cards.
type wsProgressBudget struct{ quotaAccount }

func (b *wsProgressBudget) take(chat string, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buckets == nil {
		b.buckets = make(map[quotaTarget]*quotaBucket)
	}
	if now.Sub(b.lastSweep) >= time.Minute {
		b.sweep(now)
	}
	key := quotaTarget{recipient: chat}
	q := b.buckets[key]
	if q == nil {
		q = &quotaBucket{}
		b.buckets[key] = q
	}
	q.prune(now)
	if ok, _ := q.delay(now, quotaLimits{minute: 12, hour: 600}); !ok {
		return false
	}
	q.history = append(q.history, now)
	return true
}

type wsProgressReply struct {
	p        *WSPlatform
	ctx      context.Context
	rc       wsReplyContext
	started  time.Time
	streamID string
	tr       *core.I18n
	mu       sync.Mutex
	summary  string
	stop     chan struct{}
	done     chan struct{}
	// The worker owns open until done closes. Finish then has exclusive use.
	open bool
}

func (p *WSPlatform) StartProgressReply(ctx context.Context, replyCtx any, started time.Time, lang core.Language) core.ProgressReply {
	rc, ok := replyCtx.(wsReplyContext)
	if !p.liveProgress || !ok || rc.state == nil || rc.reqID == "" || rc.chatID == "" {
		return nil
	}
	tr := core.NewI18n(lang)
	r := &wsProgressReply{p: p, ctx: ctx, rc: rc, started: started, tr: tr, streamID: rand.Text(),
		summary: tr.T(core.MsgProgressStart), stop: make(chan struct{}), done: make(chan struct{})}
	go r.run(wsProgressDelay, wsProgressInterval, wsProgressHeartbeat, wsProgressLifetime)
	return r
}

// Update coalesces bursts without blocking the agent event reader on network I/O.
func (r *wsProgressReply) Update(summary string) {
	r.mu.Lock()
	r.summary = summary
	r.mu.Unlock()
}

func (r *wsProgressReply) run(delay, interval, heartbeat, lifetime time.Duration) {
	defer close(r.done)
	timer := time.NewTimer(time.Until(r.started.Add(delay)))
	defer timer.Stop()
	var expiry <-chan time.Time
	var last string
	var lastSent time.Time
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-r.stop:
			return
		case <-expiry:
			r.open = false
			if err := r.send(r.tr.T(core.MsgProgressLater), true); err != nil {
				slog.Warn("wecom-ws: could not close long progress reply", "error", err)
			}
			return
		case <-timer.C:
		}
		select {
		case <-r.stop:
			return
		default:
		}
		r.mu.Lock()
		summary := r.summary
		r.mu.Unlock()
		now := time.Now()
		// Wake at the heartbeat deadline even when it falls between status
		// checks. Each successful edit restarts both intervals.
		if summary == last && !lastSent.IsZero() {
			if remaining := heartbeat - now.Sub(lastSent); remaining > 0 {
				timer.Reset(min(interval, remaining))
				continue
			}
		}
		timer.Reset(interval)
		if !r.p.progressBudget.take(r.rc.chatID, now) {
			continue
		}
		body := "⏳ **" + r.tr.Tf(core.MsgProgressHeading, now.Sub(r.started).Truncate(time.Second)) + "**\n" + summary
		if err := r.send(body, false); err != nil {
			slog.Warn("wecom-ws: progress update failed, keeping normal final delivery", "error", err)
			return
		}
		if !r.open {
			expiry = time.After(time.Until(now.Add(lifetime)))
			r.open = true
		}
		last, lastSent = summary, now
	}
}

func (r *wsProgressReply) Finish(answer string) bool {
	close(r.stop)
	<-r.done
	if !r.open {
		return false
	}
	answer = repairBoldFlanking(answer)
	tooLong := len(answer) > wsStreamMaxBytes
	if tooLong {
		answer = r.tr.T(core.MsgProgressLong)
	}
	if err := r.send(answer, true); err != nil {
		// A missing final ACK is not evidence of failure. Do not blindly
		// resend a possibly delivered answer as a second message.
		uncertain := errors.Is(err, core.ErrMaybeDelivered)
		slog.Warn("wecom-ws: progress finalization failed", "uncertain", uncertain, "error", err)
		return !tooLong && uncertain
	}
	return !tooLong
}

func (r *wsProgressReply) send(body string, finish bool) error {
	rc := r.rc
	rc.state.mu.Lock()
	defer rc.state.mu.Unlock()
	if rc.state.unusable {
		return errors.New("wecom-ws: progress callback retired")
	}
	ctx, cancel := r.p.quota.context(r.ctx)
	defer cancel()
	if !finish {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, wsAckTimeout+time.Second)
		defer stop()
	}
	return r.p.writeAndWaitCallbackAck(ctx, wsStreamFrame(rc.reqID, r.streamID, body, finish), rc)
}

func wsStreamFrame(reqID, id, content string, finish bool) map[string]any {
	return map[string]any{
		"cmd":     "aibot_respond_msg",
		"headers": map[string]string{"req_id": reqID},
		"body": map[string]any{
			"msgtype": "stream",
			"stream":  map[string]any{"id": id, "finish": finish, "content": content},
		},
	}
}
