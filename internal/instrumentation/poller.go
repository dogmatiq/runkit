package instrumentation

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/dogmatiq/cosyne"
	"github.com/dogmatiq/runkit/internal/failure"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// Poller calls a function that returns a value of type T repeatedly, and keeps
// the latest successful result.
//
// Typically T encapsulates several related metrics that can be measured in a
// batch.
type Poller[T any] struct {
	// Poll returns the value to keep. The poller calls it in a read-only
	// transaction in DB.
	Poll func(
		ctx context.Context,
		q xsql.Querier,
	) (T, error)

	// DB is the database that Poll queries.
	DB *sql.DB

	// DutyCycle limits the time spent calling Poll by this poller and the
	// others that share it.
	DutyCycle *DutyCycle

	// EngineFailurePolicy sets the delay after a call to Poll fails, and when
	// the failures are logged as an ERROR.
	EngineFailurePolicy failure.Policy

	// EngineLogger is the target for log messages about failed calls to Poll.
	EngineLogger *slog.Logger

	// m guards the callers, stop and done fields.
	m sync.Mutex

	// callers is the number of callers that have acquired the result and not
	// yet released it.
	callers int

	// stop stops the loop that calls Poll, which runs only while some caller
	// has acquired the result.
	stop context.CancelFunc

	// done is closed when the latest loop has returned. It is nil until the
	// first loop starts.
	done <-chan struct{}

	// latest is the result that the poller has published.
	latest cosyne.Observable[Result[T]]
}

// Result is the latest value that a [Poller] keeps.
type Result[T any] struct {
	// Value is what the latest successful call to Poll returned.
	Value T

	// PolledAt is when that call started. It is the zero time until a call
	// succeeds.
	PolledAt time.Time

	// Err is the error that the latest call to Poll returned, if that call
	// failed and the poller has logged the failures as an ERROR. Value may then
	// be out of date.
	Err error
}

// Acquire returns the poller's result, and a function that releases it. The
// poller only runs while its value has been acquired by at least one caller.
func (p *Poller[T]) Acquire() (cosyne.ObservableR[Result[T]], func()) {
	for {
		finishing := p.addCaller()
		if finishing == nil {
			return &p.latest, sync.OnceFunc(p.removeCaller)
		}

		<-finishing
	}
}

// addCaller counts a new caller of [Poller.Acquire], and starts the loop that
// calls Poll if it is the first. It returns nil, unless the loop of an earlier
// run is still returning. Then it returns a channel that is closed when that
// loop has returned, and the caller must wait and try again.
func (p *Poller[T]) addCaller() <-chan struct{} {
	p.m.Lock()
	defer p.m.Unlock()

	if p.callers == 0 {
		// A new run starts from an empty result. The code waits for the loop of
		// the earlier run to return, because otherwise that loop could publish
		// its last value into the new run.
		if p.done != nil {
			select {
			case <-p.done:
			default:
				return p.done
			}
		}

		ctx, stop := context.WithCancel(context.Background())
		done := make(chan struct{})

		p.stop = stop
		p.done = done

		go func() {
			defer close(done)
			p.pollRepeatedly(ctx)
			p.latest.Store(Result[T]{})
		}()
	}

	p.callers++

	return nil
}

// removeCaller counts the release of a caller's result, and stops the loop when
// it counts the last one.
func (p *Poller[T]) removeCaller() {
	p.m.Lock()
	defer p.m.Unlock()

	p.callers--

	if p.callers == 0 {
		p.stop()
	}
}

// pollRepeatedly calls Poll until ctx is canceled.
//
// A failed call extends a streak of failures, and the loop waits for the time
// that the streak gives before it calls Poll again. A successful call ends the
// streak.
func (p *Poller[T]) pollRepeatedly(ctx context.Context) {
	const description = "measure the engine's metrics"

	var streak failure.Streak

	for {
		err := p.DutyCycle.Run(
			ctx,
			func(ctx context.Context) error {
				polledAt := time.Now()

				value, err := p.poll(ctx)
				if err != nil {
					return err
				}

				streak.End(ctx, description, p.EngineLogger)

				p.latest.Store(
					Result[T]{
						Value:    value,
						PolledAt: polledAt,
					},
				)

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
			p.EngineFailurePolicy,
			p.EngineLogger,
			err,
		)

		if streak.FailureLoggedAsError {
			// The loop is the only writer of latest, so the result that it loads
			// is the one that it stored last.
			result, _ := p.latest.Load()
			result.Err = err
			p.latest.Store(result)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Until(nextAttemptAt)):
		}
	}
}

// poll calls Poll in a read-only transaction in p.DB.
func (p *Poller[T]) poll(ctx context.Context) (T, error) {
	var value T

	err := xsql.Transact(
		ctx,
		p.DB,
		func(ctx context.Context, tx *sql.Tx) error {
			// With parallel workers off, the time that a query takes is at least
			// its processor time, which the duty cycle can't otherwise see. The
			// driver sends a statement with no arguments as one query, so this
			// takes one round trip.
			if _, err := tx.ExecContext(
				ctx,
				`SET TRANSACTION READ ONLY;
				SET LOCAL max_parallel_workers_per_gather = 0`,
			); err != nil {
				return fmt.Errorf("unable to prepare the transaction: %w", err)
			}

			var err error
			value, err = p.Poll(ctx, tx)
			return err
		},
	)

	return value, err
}
