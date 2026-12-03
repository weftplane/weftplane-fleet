package fleetctl

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/weftplane/weftplane-fleet/internal/agentfleet"
)

// errWatchClosed marks a watch stream the server ended (timeout, 410) — the
// outer loop re-lists and re-establishes.
var errWatchClosed = errors.New("fleet watch closed")

// Run drives the fleet watch loop until ctx is done: an initial list seeds
// the reconciles and the watch resourceVersion; watch events and a resync
// ticker both land in Reconcile. The resync tick is the bound on source-
// digest change pickup (≤ Resync; the 2 s delivery SLO deviation is a
// documented tradeoff — the source is re-read per reconcile, cheap
// GETs against the hub API). A watch that ends is re-established after a
// backoff, never fatal. A deleted fleet reconciles to NotFound and keeps its
// last-published payload serving: removing intent must not blank running
// clusters (§3.3 conservative).
func (c *Controller) Run(ctx context.Context) error {
	resync := c.opts.Resync
	if resync <= 0 {
		resync = 30 * time.Second
	}
	tick := time.NewTicker(resync)
	defer tick.Stop()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rv, err := c.listAndReconcile(ctx)
		if err != nil {
			slog.Error("fleet list failed", "err", err)
			if !sleepCtx(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}
		w, err := c.watchClient(c.opts.Namespace).Watch(ctx, metav1.ListOptions{ResourceVersion: rv, Watch: true})
		if err != nil {
			slog.Error("fleet watch failed", "err", err)
			if !sleepCtx(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}
		err = c.pumpWatch(ctx, w, tick.C)
		w.Stop()
		if errors.Is(err, errWatchClosed) || errors.Is(err, context.Canceled) {
			if !sleepCtx(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}
		if err != nil {
			return err
		}
	}
}

func (c *Controller) pumpWatch(ctx context.Context, w watch.Interface, resync <-chan time.Time) error {
	ch := w.ResultChan()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-resync:
			// Re-list rather than replay: the tick also picks up source
			// digest changes, which the watch cannot see (the AgentRelease
			// is not the watched kind).
			if _, err := c.listAndReconcile(ctx); err != nil {
				slog.Warn("fleet resync failed", "err", err)
			}
		case ev, ok := <-ch:
			if !ok {
				return errWatchClosed
			}
			switch ev.Type {
			case watch.Added, watch.Modified, watch.Deleted:
			case watch.Error:
				slog.Warn("fleet watch error event", "status", fmt.Sprintf("%v", ev.Object))
				continue
			default:
				continue
			}
			f, ok := ev.Object.(*agentfleet.AgentFleet)
			if !ok {
				slog.Warn("fleet watch: undecodable event object", "type", fmt.Sprintf("%T", ev.Object))
				continue
			}
			if err := c.Reconcile(ctx, f.GetNamespace(), f.GetName()); err != nil {
				// Note: a deleted fleet is handled inside Reconcile (drop at
				// the Get site) — referent 404s must NOT drop the run.
				slog.Warn("reconcile failed", "fleet", f.GetNamespace()+"/"+f.GetName(), "err", err)
			}
		}
	}
}

// listAndReconcile reconciles every fleet in scope and returns the list
// resourceVersion for the follow-up watch.
func (c *Controller) listAndReconcile(ctx context.Context) (string, error) {
	l, err := c.fleetClient(c.opts.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	for i := range l.Items {
		f := &l.Items[i]
		if err := c.Reconcile(ctx, f.GetNamespace(), f.GetName()); err != nil {
			slog.Warn("reconcile failed", "fleet", f.GetNamespace()+"/"+f.GetName(), "err", err)
		}
	}
	return l.GetResourceVersion(), nil
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
