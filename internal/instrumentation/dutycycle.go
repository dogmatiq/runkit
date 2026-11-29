package instrumentation

import (
	"context"
	"math"
	"sync"
	"time"
)

// DutyCycle limits how much of the time the callers of [DutyCycle.Run] spend
// running their functions, together.
//
// It runs one function at a time, and waits after each one. For example, with
// a maximum of 0.1, the next function starts at least 20 seconds after the
// start of one that ran for 2 seconds.
type DutyCycle struct {
	// Max is the largest fraction of the time that the functions spend running,
	// together. It must be above 0 and at most 1.
	Max float64

	// MinInterval is the shortest time between the starts of two calls to the
	// same function. It must be positive.
	MinInterval time.Duration

	// init guards creation of the turn channel.
	init sync.Once

	// turn holds a value while one call to Run waits for readyAt or runs its
	// function.
	turn chan struct{}

	// readyAt is the earliest time at which the next function may start. Only
	// the call to Run that put the value in turn reads or writes it.
	readyAt time.Time
}

// Run calls fn repeatedly, taking turns with the other calls to Run.
//
// Each call to fn starts at least d.MinInterval after the start of the
// previous one. Run returns the error of ctx when ctx is canceled, and the
// error of fn when fn returns one.
//
// It panics unless d.MinInterval is positive and d.Max is above 0 and at most
// 1.
func (d *DutyCycle) Run(
	ctx context.Context,
	fn func(context.Context) error,
) error {
	if d.MinInterval <= 0 {
		panic("minimum interval must be positive")
	}

	if d.Max <= 0 || d.Max > 1 {
		panic("maximum duty cycle must be above 0 and at most 1")
	}

	d.init.Do(func() {
		d.turn = make(chan struct{}, 1)
	})

	var previous time.Time

	for {
		if err := waitUntil(ctx, previous.Add(d.MinInterval)); err != nil {
			return err
		}

		started, err := d.call(ctx, fn)
		if err != nil {
			return err
		}

		previous = started
	}
}

// call calls fn after it has put a value in turn and readyAt has passed.
//
// It moves readyAt for the next function, and returns the time at which fn
// started.
func (d *DutyCycle) call(
	ctx context.Context,
	fn func(context.Context) error,
) (time.Time, error) {
	select {
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	case d.turn <- struct{}{}:
	}
	defer func() { <-d.turn }()

	if err := waitUntil(ctx, d.readyAt); err != nil {
		return time.Time{}, err
	}

	started := time.Now()
	err := fn(ctx)

	// Starting the next function at least elapsed/d.Max after fn started keeps
	// the share of that time that fn spent running within d.Max. Rounding the
	// gap up keeps the share from exceeding d.Max.
	elapsed := time.Since(started)
	gap := time.Duration(math.Ceil(float64(elapsed) / d.Max))
	d.readyAt = started.Add(gap)

	return started, err
}

// waitUntil returns nil at time t, or the error of ctx if ctx is canceled
// before then.
func waitUntil(ctx context.Context, t time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(t)):
		return nil
	}
}
