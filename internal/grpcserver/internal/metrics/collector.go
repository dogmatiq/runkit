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

// Collector measures a list of [Group] values repeatedly while at least one
// caller is watching, and publishes the [Merge] of the groups' latest
// [SampleSet] values.
//
// A caller starts watching by calling [Collector.Acquire], and stops by
// releasing the result of that call. While nobody is watching, the collector
// does not measure and holds no samples.
//
// Each group has its own loop. The loop measures the group with
// [dutycycle.Run], and publishes the group's sample set as soon as the group
// has been measured, without waiting for any other group.
//
// If a group fails, its loop retries the measurement, and the group's last
// sample set stays in the published [Result]. When the failures reach the point
// at which [failure.Streak] logs an ERROR, the collector also publishes the
// error in the result. The error stays until the group's next successful
// measurement.
type Collector struct {
	// Groups is the list of groups to measure. No two groups may report the
	// same metric.
	Groups []Group

	// MinInterval is the shortest time between the starts of two measurements
	// of one group. It must be positive.
	MinInterval time.Duration

	// MaxDutyCycle is the largest fraction of the time that the collector may
	// spend measuring one group. It must be above 0 and at most 1. See
	// [dutycycle.Run].
	MaxDutyCycle float64

	// EngineFailurePolicy is how the collector responds to the failure of a
	// measurement.
	EngineFailurePolicy failure.Policy

	// EngineLogger is the target for log messages about the collector.
	EngineLogger *slog.Logger

	// m guards the watchers, stop, done and results fields.
	m sync.Mutex

	// watchers is the number of callers that are watching.
	watchers int

	// stop stops the loops that measure the groups, which run only while some
	// caller is watching.
	stop context.CancelFunc

	// done is closed when the loops of the latest run have all returned. It is
	// nil until the first run starts.
	done <-chan struct{}

	// results holds the latest result of each group, in the order of Groups.
	results []Result

	// latest is the result that the collector has published.
	latest cosyne.Observable[Result]
}

// Acquire returns the observable result of the collector, and a function that
// stops watching it. The caller must call the function when it no longer needs
// the result. Calling it again has no effect.
//
// The collector starts measuring when the first caller acquires the result, and
// stops when every caller has released it.
//
// When it starts measuring, it panics unless MinInterval is positive and
// MaxDutyCycle is above 0 and at most 1. It also panics then if two groups
// report the same metric.
func (c *Collector) Acquire() (cosyne.ObservableR[Result], func()) {
	for {
		finishing := c.addWatcher()
		if finishing == nil {
			return &c.latest, sync.OnceFunc(c.removeWatcher)
		}

		<-finishing
	}
}

// addWatcher counts a new caller of [Collector.Acquire], and starts the loops
// that measure the groups if it is the first. It returns nil, unless the loops
// of an earlier run are still returning. Then it returns a channel that is
// closed when they have all returned, and the caller must wait and try again.
func (c *Collector) addWatcher() <-chan struct{} {
	c.m.Lock()
	defer c.m.Unlock()

	if c.watchers == 0 {
		// A new run starts from empty sample sets, so the loops of the earlier run
		// must have returned. Otherwise one of them could publish its last
		// measurement into the new run.
		if c.done != nil {
			select {
			case <-c.done:
			default:
				return c.done
			}
		}

		c.validate()

		ctx, stop := context.WithCancel(context.Background())
		done := make(chan struct{})

		c.stop = stop
		c.done = done
		c.results = make([]Result, len(c.Groups))

		go func() {
			defer close(done)

			var loops sync.WaitGroup
			for index, group := range c.Groups {
				loops.Go(func() { c.measureRepeatedly(ctx, index, group) })
			}
			loops.Wait()

			c.latest.Store(Result{})
		}()
	}

	c.watchers++

	return nil
}

// validate panics if the fields that a caller fills in are not valid. The loops
// that measure the groups would otherwise panic in their own goroutines.
func (c *Collector) validate() {
	if c.MinInterval <= 0 {
		panic("metrics minimum interval must be positive")
	}

	if c.MaxDutyCycle <= 0 || c.MaxDutyCycle > 1 {
		panic("metrics maximum duty cycle must be above 0 and at most 1")
	}

	reported := map[uint32]struct{}{}
	for _, g := range c.Groups {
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
func (c *Collector) removeWatcher() {
	c.m.Lock()
	defer c.m.Unlock()

	c.watchers--

	if c.watchers == 0 {
		c.stop()
	}
}

// measureRepeatedly measures one group until ctx is canceled.
//
// A failed measurement extends a streak of failures, and the loop waits for
// the time that the streak gives before it measures again. A successful
// measurement ends the streak.
func (c *Collector) measureRepeatedly(
	ctx context.Context,
	index int,
	group Group,
) {
	const description = "measure the engine's metrics"

	var streak failure.Streak

	for {
		err := dutycycle.Run(
			ctx,
			c.MinInterval,
			c.MaxDutyCycle,
			func(ctx context.Context) error {
				m, err := group.Measure(ctx)
				if err != nil {
					return err
				}

				streak.End(ctx, description, c.EngineLogger)
				c.succeeded(index, m)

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
			c.EngineFailurePolicy,
			c.EngineLogger,
			err,
		)

		if streak.FailureLoggedAsError {
			c.failed(index, err)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Until(nextAttemptAt)):
		}
	}
}

// succeeded publishes the group's sample set after the given measurement, if it
// changed, and clears any error that the group has published.
func (c *Collector) succeeded(index int, m *Measurement) {
	c.m.Lock()
	defer c.m.Unlock()

	result := &c.results[index]

	next, changed := result.Samples.AfterMeasuring(m)
	result.Samples = next

	if changed || result.Err != nil {
		result.Err = nil
		c.publish()
	}
}

// failed publishes the error of the group.
func (c *Collector) failed(index int, err error) {
	c.m.Lock()
	defer c.m.Unlock()

	c.results[index].Err = err
	c.publish()
}

// publish stores the merge of the groups' sample sets, and the error of any
// group that has one, as the latest result. The caller must hold c.m.
func (c *Collector) publish() {
	var err error

	sampleSets := make([]SampleSet, len(c.results))

	for i, result := range c.results {
		sampleSets[i] = result.Samples

		if err == nil {
			err = result.Err
		}
	}

	c.latest.Store(
		Result{
			Samples: Merge(sampleSets...),
			Err:     err,
		},
	)
}

// Result is a [SampleSet] and the error, if any, of the measuring that produced
// it.
//
// A [Collector] keeps one result for each group, and publishes the result of
// merging them.
type Result struct {
	// Samples holds the latest samples. It has no samples until a group has
	// been measured. In a collector's published result, it is the [Merge] of the
	// groups' sample sets.
	Samples SampleSet

	// Err is the error of measuring that has failed for long enough that
	// [failure.Streak] logged an ERROR, until the next successful measurement.
	// It is nil if there is no such error. In a collector's published result, it
	// is the error of one failing group, if several are failing.
	Err error
}
