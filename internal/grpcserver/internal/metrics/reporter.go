package metrics

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/dogmatiq/cosyne"
	"github.com/dogmatiq/runkit/internal/dutycycle"
	"github.com/dogmatiq/runkit/internal/failure"
)

// Reporter measures a list of [Group] values repeatedly while at least one
// caller is watching, and publishes the [Merge] of the groups' latest
// [Snapshot] values.
//
// A caller starts watching by calling [Reporter.Acquire], and stops by
// releasing the result of that call. While nobody is watching, the reporter does
// not measure and holds no samples.
//
// Each group has its own loop. The loop measures the group with
// [dutycycle.Run], and publishes the group's snapshot as soon as the group has
// been measured, without waiting for any other group.
//
// If a group fails, its loop retries the measurement, and the group's last
// snapshot stays in the published [Result]. When the failures reach the point at
// which [failure.Streak] logs an ERROR, the reporter also publishes the error in
// the result. The error stays until the group's next successful measurement.
type Reporter struct {
	// Groups is the list of groups to measure. No two groups may report the
	// same metric.
	Groups []Group

	// MinInterval is the shortest time between the starts of two measurements
	// of one group. It must be positive.
	MinInterval time.Duration

	// MaxDutyCycle is the largest fraction of the time that the reporter may
	// spend measuring one group. It must be above 0 and at most 1. See
	// [dutycycle.Run].
	MaxDutyCycle float64

	// EngineFailurePolicy is how the reporter responds to the failure of a
	// measurement.
	EngineFailurePolicy failure.Policy

	// EngineLogger is the target for log messages about the reporter.
	EngineLogger *slog.Logger

	// m guards the watchers, stop, done, snapshots and errs fields.
	m sync.Mutex

	// watchers is the number of callers that are watching.
	watchers int

	// stop stops the loops that measure the groups, which run only while some
	// caller is watching.
	stop context.CancelFunc

	// done is closed when the loops of the latest run have all returned. It is
	// nil until the first run starts.
	done <-chan struct{}

	// snapshots holds the latest snapshot of each group, in the order of Groups.
	snapshots []Snapshot

	// errs holds, for each group in the order of Groups, the error that the
	// group's loop has published, or nil.
	errs []error

	// latest is the result that the reporter has published.
	latest cosyne.Observable[Result]
}

// Acquire returns the observable result of the reporter, and a function that
// stops watching it. The caller must call the function when it no longer needs
// the result. Calling it again has no effect.
//
// The reporter starts measuring when the first caller acquires the result, and
// stops when every caller has released it.
//
// When it starts measuring, it panics unless MinInterval is positive and
// MaxDutyCycle is above 0 and at most 1. It also panics then if two groups
// report the same metric.
func (r *Reporter) Acquire() (cosyne.ObservableR[Result], func()) {
	for {
		finishing := r.addWatcher()
		if finishing == nil {
			return &r.latest, sync.OnceFunc(r.removeWatcher)
		}

		<-finishing
	}
}

// addWatcher counts a new caller of [Reporter.Acquire], and starts the loops
// that measure the groups if it is the first. It returns nil, unless the loops
// of an earlier run are still returning. Then it returns a channel that is
// closed when they have all returned, and the caller must wait and try again.
func (r *Reporter) addWatcher() <-chan struct{} {
	r.m.Lock()
	defer r.m.Unlock()

	if r.watchers == 0 {
		// A new run starts from empty snapshots, so the loops of the earlier run
		// must have returned. Otherwise one of them could publish its last
		// measurement into the new run.
		if r.done != nil {
			select {
			case <-r.done:
			default:
				return r.done
			}
		}

		r.validate()

		ctx, stop := context.WithCancel(context.Background())
		done := make(chan struct{})

		r.stop = stop
		r.done = done
		r.snapshots = make([]Snapshot, len(r.Groups))
		r.errs = make([]error, len(r.Groups))

		go func() {
			defer close(done)

			var loops sync.WaitGroup
			for index, group := range r.Groups {
				loops.Go(func() { r.measureRepeatedly(ctx, index, group) })
			}
			loops.Wait()

			r.latest.Store(Result{})
		}()
	}

	r.watchers++

	return nil
}

// validate panics if the fields that a caller fills in are not valid. The loops
// that measure the groups would otherwise panic in their own goroutines.
func (r *Reporter) validate() {
	if r.MinInterval <= 0 {
		panic("metrics minimum interval must be positive")
	}

	if r.MaxDutyCycle <= 0 || r.MaxDutyCycle > 1 {
		panic("metrics maximum duty cycle must be above 0 and at most 1")
	}

	reported := map[uint32]struct{}{}
	for _, g := range r.Groups {
		for index := range g.metrics {
			if _, ok := reported[index]; ok {
				panic(fmt.Sprintf("two groups report %s", g.manifest.names[index]))
			}
			reported[index] = struct{}{}
		}
	}
}

// removeWatcher counts the end of a caller's watching, and stops measuring when
// it counts the last one.
func (r *Reporter) removeWatcher() {
	r.m.Lock()
	defer r.m.Unlock()

	r.watchers--

	if r.watchers == 0 {
		r.stop()
	}
}

// measureRepeatedly measures one group until ctx is canceled.
//
// A failed measurement extends a streak of failures, and the loop waits for
// the time that the streak gives before it measures again. A successful
// measurement ends the streak.
func (r *Reporter) measureRepeatedly(
	ctx context.Context,
	index int,
	group Group,
) {
	const description = "measure the engine's metrics"

	var streak failure.Streak

	for {
		err := dutycycle.Run(
			ctx,
			r.MinInterval,
			r.MaxDutyCycle,
			func(ctx context.Context) error {
				m, err := group.Measure(ctx)
				if err != nil {
					return err
				}

				streak.End(ctx, description, r.EngineLogger)
				r.succeeded(index, m)

				return nil
			},
		)

		// The only other error that Run returns is the error of ctx.
		if ctx.Err() != nil {
			return
		}

		nextAttemptAt := streak.Extend(
			ctx,
			description,
			r.EngineFailurePolicy,
			r.EngineLogger,
			err,
		)

		if streak.FailureLoggedAsError {
			r.failed(index, err)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Until(nextAttemptAt)):
		}
	}
}

// succeeded publishes the group's snapshot after the given measurement, if it
// changed, and clears any error that the group has published.
func (r *Reporter) succeeded(index int, m *Measurement) {
	r.m.Lock()
	defer r.m.Unlock()

	next, changed := r.snapshots[index].AfterMeasuring(m)
	r.snapshots[index] = next

	if changed || r.errs[index] != nil {
		r.errs[index] = nil
		r.publish()
	}
}

// failed publishes the error of the group.
func (r *Reporter) failed(index int, err error) {
	r.m.Lock()
	defer r.m.Unlock()

	r.errs[index] = err
	r.publish()
}

// publish stores the merge of the groups' snapshots, and the error of any group
// that has one, as the latest result. The caller must hold r.m.
func (r *Reporter) publish() {
	var err error
	for _, e := range r.errs {
		if e != nil {
			err = e
			break
		}
	}

	r.latest.Store(
		Result{
			Snapshot: Merge(r.snapshots...),
			Err:      err,
		},
	)
}

// Result is what a [Reporter] has published: the merged [Snapshot] of its
// groups, and the error of any group that is failing.
type Result struct {
	// Snapshot is the [Merge] of the latest snapshot of every group. It has no
	// samples until a group has been measured.
	Snapshot Snapshot

	// Err is the error of a group that has failed for long enough that
	// [failure.Streak] logged an ERROR, until the group's next successful
	// measurement. If several groups are in that state, it is the error of one
	// of them. It is nil if no group is.
	Err error
}
