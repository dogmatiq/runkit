package metrics_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dogmatiq/cosyne"
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/x/xerrors"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"github.com/dogmatiq/spruce"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
)

func TestCollector(t *testing.T) {
	var (
		zero        SampleSet
		lengthName  = string(proto.MessageName(new(metricsgrpc.EventStreamLength)))
		bindingName = string(proto.MessageName(new(metricsgrpc.AggregateInstanceEventStreamBindings)))
	)

	// newCollector returns a collector of the given groups.
	newCollector := func(t testing.TB, groups ...Group) *Collector {
		return &Collector{
			Groups:              groups,
			MinInterval:         time.Second,
			MaxDutyCycle:        1,
			EngineFailurePolicy: xtesting.FailurePolicy(),
			EngineLogger:        spruce.NewTestLogger(t),
		}
	}

	// lengthsGroup returns a group of the event stream length metric. Its check
	// reports the watermark that the given function returns for the subject "a",
	// or fails with the error that the function returns.
	lengthsGroup := func(watermark func() (uint64, error)) Group {
		return NewGroup(
			ClusterManifest,
			func(_ context.Context, m *Measurement) error {
				w, err := watermark()
				if err != nil {
					return err
				}

				m.Report(
					metricsgrpc.NewEventStreamLengthBuilder().
						WithSubject(subjectOf('a')).
						WithWatermark(w).
						Build(),
				)

				return nil
			},
			lengthName,
		)
	}

	// constantLengthsGroup returns a group of the event stream length metric
	// that always reports the given watermark.
	constantLengthsGroup := func(watermark uint64) Group {
		return lengthsGroup(func() (uint64, error) { return watermark, nil })
	}

	// bindingsGroup returns a group of the bindings metric that reports a
	// sample for the subject "b".
	bindingsGroup := func() Group {
		return NewGroup(
			ClusterManifest,
			func(_ context.Context, m *Measurement) error {
				m.Report(
					metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
						WithSubject(
							metricsgrpc.NewHandlerEventStreamSubjectBuilder().
								WithHandlerKey(uuidOf('h')).
								WithEventStreamId(uuidOf('b')).
								Build(),
						).
						WithCurrentCount(1).
						Build(),
				)
				return nil
			},
			bindingName,
		)
	}

	// blockedGroup returns a group of the bindings metric whose check waits
	// until its context is canceled.
	blockedGroup := func() Group {
		return NewGroup(
			ClusterManifest,
			func(ctx context.Context, _ *Measurement) error {
				<-ctx.Done()
				return ctx.Err()
			},
			bindingName,
		)
	}

	// settle waits until the collector can do no more without time passing, then
	// returns its latest result.
	settle := func(result cosyne.ObservableR[Result]) Result {
		synctest.Wait()
		r, _ := result.Load()
		return r
	}

	// subjectsOf returns the subjects of the result's samples, in order.
	subjectsOf := func(r Result) []string {
		var subjects []string

		for message := range r.Samples.ChangesSince(zero) {
			subjects = append(subjects, labelOf(message.GetSample()))
		}

		slices.Sort(subjects)

		return subjects
	}

	// watermarkOf returns the watermark of the result's sample for subject "a".
	watermarkOf := func(t testing.TB, r Result) uint64 {
		t.Helper()

		for message := range r.Samples.ChangesSince(zero) {
			sample := message.GetSample()
			if !sample.HasEventStreamLength() || labelOf(sample) != "a" {
				continue
			}

			return sample.GetEventStreamLength().GetWatermark()
		}

		t.Fatal("the result has no sample for the subject")
		return 0
	}

	t.Run("func Acquire()", func(t *testing.T) {
		t.Run("it publishes the samples of every group", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newCollector(
					t,
					constantLengthsGroup(1),
					bindingsGroup(),
				)

				result, release := r.Acquire()
				defer release()

				got := subjectsOf(settle(result))
				if !slices.Equal(got, []string{"a", "b"}) {
					t.Fatalf("got subjects %q, want a and b", got)
				}
			})
		})

		t.Run("it publishes the samples of a group without waiting for the other groups", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newCollector(
					t,
					constantLengthsGroup(1),
					blockedGroup(),
				)

				result, release := r.Acquire()
				defer release()

				got := subjectsOf(settle(result))
				if !slices.Equal(got, []string{"a"}) {
					t.Fatalf("got subjects %q, want a", got)
				}
			})
		})

		t.Run("it measures each group again after the minimum interval", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Uint64

				r := newCollector(
					t,
					lengthsGroup(func() (uint64, error) {
						return calls.Add(1), nil
					}),
				)

				result, release := r.Acquire()
				defer release()

				if got := watermarkOf(t, settle(result)); got != 1 {
					t.Fatalf("got watermark %d, want 1", got)
				}

				time.Sleep(r.MinInterval)

				if got := watermarkOf(t, settle(result)); got != 2 {
					t.Fatalf("got watermark %d, want 2", got)
				}
			})
		})

		t.Run("it measures until every caller has released the result", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Uint64

				r := newCollector(
					t,
					lengthsGroup(func() (uint64, error) {
						return calls.Add(1), nil
					}),
				)

				_, releaseFirst := r.Acquire()
				_, releaseSecond := r.Acquire()
				synctest.Wait()

				releaseFirst()
				time.Sleep(r.MinInterval)
				synctest.Wait()

				if got := calls.Load(); got != 2 {
					t.Fatalf("got %d measurements, want 2 while a caller holds the result", got)
				}

				releaseSecond()
				synctest.Wait()

				stopped := calls.Load()

				time.Sleep(time.Hour)
				synctest.Wait()

				if got := calls.Load(); got != stopped {
					t.Fatalf("got %d measurements, want %d after every caller released the result", got, stopped)
				}
			})
		})

		t.Run("it ignores a second call of the function that releases the result", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Uint64

				r := newCollector(
					t,
					lengthsGroup(func() (uint64, error) {
						return calls.Add(1), nil
					}),
				)

				_, releaseFirst := r.Acquire()
				_, releaseSecond := r.Acquire()
				defer releaseSecond()

				releaseFirst()
				releaseFirst()

				time.Sleep(r.MinInterval)
				synctest.Wait()

				if got := calls.Load(); got != 2 {
					t.Fatalf("got %d measurements, want 2 while a caller holds the result", got)
				}
			})
		})

		t.Run("it publishes no samples to a caller that acquires the result after measuring stopped", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Uint64

				// The first measurement reports a sample, and the later ones wait,
				// so the second run can't report one before the test looks.
				r := newCollector(
					t,
					NewGroup(
						ClusterManifest,
						func(ctx context.Context, m *Measurement) error {
							if calls.Add(1) > 1 {
								<-ctx.Done()
								return ctx.Err()
							}

							m.Report(
								metricsgrpc.NewEventStreamLengthBuilder().
									WithSubject(subjectOf('a')).
									WithWatermark(1).
									Build(),
							)

							return nil
						},
						lengthName,
					),
				)

				result, release := r.Acquire()
				if got := subjectsOf(settle(result)); !slices.Equal(got, []string{"a"}) {
					t.Fatalf("got subjects %q, want a", got)
				}

				release()
				synctest.Wait()

				result, release = r.Acquire()
				defer release()

				if got := subjectsOf(settle(result)); len(got) != 0 {
					t.Fatalf("got subjects %q, want none", got)
				}
			})
		})

		t.Run("it waits for the loops of the earlier run to return before it measures again", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Uint64
				unblock := make(chan struct{})

				// The first measurement ignores its context, so it ends after the
				// caller releases the result. Every later one waits.
				r := newCollector(
					t,
					NewGroup(
						ClusterManifest,
						func(ctx context.Context, m *Measurement) error {
							if calls.Add(1) > 1 {
								<-ctx.Done()
								return ctx.Err()
							}

							<-unblock
							m.Report(
								metricsgrpc.NewEventStreamLengthBuilder().
									WithSubject(subjectOf('a')).
									WithWatermark(1).
									Build(),
							)

							return nil
						},
						lengthName,
					),
				)

				_, release := r.Acquire()
				synctest.Wait()
				release()

				var releaseAgain func()

				acquired := make(chan cosyne.ObservableR[Result], 1)
				go func() {
					var result cosyne.ObservableR[Result]
					result, releaseAgain = r.Acquire()
					acquired <- result
				}()

				synctest.Wait()

				select {
				case <-acquired:
					t.Fatal("the collector started measuring before the earlier run ended")
				default:
				}

				close(unblock)

				result := <-acquired
				defer releaseAgain()

				if got := subjectsOf(settle(result)); len(got) != 0 {
					t.Fatalf("got subjects %q, want none", got)
				}
			})
		})

		t.Run("when a measurement fails", func(t *testing.T) {
			t.Run("it keeps the group's samples, and publishes no error before the failures are logged as an ERROR", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var calls atomic.Uint64

					r := newCollector(
						t,
						lengthsGroup(func() (uint64, error) {
							if calls.Add(1) > 1 {
								return 0, errors.New("<transient>")
							}
							return 7, nil
						}),
					)

					result, release := r.Acquire()
					defer release()

					time.Sleep(10 * time.Second)

					got := settle(result)
					if got.Err != nil {
						t.Fatalf("got error %v, want none", got.Err)
					}

					if w := watermarkOf(t, got); w != 7 {
						t.Fatalf("got watermark %d, want 7", w)
					}
				})
			})

			t.Run("it publishes the error, and keeps the group's samples, once the failures are logged as an ERROR", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var calls atomic.Uint64
					cause := errors.New("<transient>")

					r := newCollector(
						t,
						lengthsGroup(func() (uint64, error) {
							if calls.Add(1) > 1 {
								return 0, cause
							}
							return 7, nil
						}),
					)

					result, release := r.Acquire()
					defer release()

					time.Sleep(time.Minute)

					got := settle(result)
					if !errors.Is(got.Err, cause) {
						t.Fatalf("got error %v, want %v", got.Err, cause)
					}

					if w := watermarkOf(t, got); w != 7 {
						t.Fatalf("got watermark %d, want 7", w)
					}
				})
			})

			t.Run("it publishes a deterministic error at once", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					cause := errors.New("<deterministic>")

					r := newCollector(
						t,
						lengthsGroup(func() (uint64, error) {
							return 0, xerrors.Deterministic(cause)
						}),
					)

					result, release := r.Acquire()
					defer release()

					if got := settle(result); !errors.Is(got.Err, cause) {
						t.Fatalf("got error %v, want %v", got.Err, cause)
					}
				})
			})

			t.Run("it clears the error when the group's next measurement succeeds, and starts a new streak of failures", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					const (
						// succeeding is the mode in which the check reports a
						// watermark.
						succeeding = iota

						// failingDeterministically is the mode in which the check
						// fails with a deterministic error.
						failingDeterministically

						// failingTransiently is the mode in which the check fails
						// with an error that is not deterministic.
						failingTransiently
					)

					var mode atomic.Int32

					r := newCollector(
						t,
						lengthsGroup(func() (uint64, error) {
							switch mode.Load() {
							case failingDeterministically:
								return 0, xerrors.Deterministic(errors.New("<deterministic>"))
							case failingTransiently:
								return 0, errors.New("<transient>")
							default:
								return 7, nil
							}
						}),
					)

					result, release := r.Acquire()
					defer release()

					synctest.Wait()

					mode.Store(failingDeterministically)
					time.Sleep(time.Minute)

					if got := settle(result); got.Err == nil {
						t.Fatal("expected an error")
					}

					// The measurement succeeds with the value that the sample set
					// already has.
					mode.Store(succeeding)
					time.Sleep(10 * time.Minute)

					got := settle(result)
					if got.Err != nil {
						t.Fatalf("got error %v, want none", got.Err)
					}

					if w := watermarkOf(t, got); w != 7 {
						t.Fatalf("got watermark %d, want 7", w)
					}

					// The new failures are too recent to log as an ERROR.
					mode.Store(failingTransiently)
					time.Sleep(10 * time.Second)

					if got := settle(result); got.Err != nil {
						t.Fatalf("got error %v, want none", got.Err)
					}
				})
			})

			t.Run("it keeps measuring the other groups", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					r := newCollector(
						t,
						lengthsGroup(func() (uint64, error) {
							return 0, xerrors.Deterministic(errors.New("<deterministic>"))
						}),
						bindingsGroup(),
					)

					result, release := r.Acquire()
					defer release()

					got := settle(result)
					if got.Err == nil {
						t.Fatal("expected an error")
					}

					if subjects := subjectsOf(got); !slices.Equal(subjects, []string{"b"}) {
						t.Fatalf("got subjects %q, want b", subjects)
					}
				})
			})
		})

		t.Run("it panics if the minimum interval is not positive", func(t *testing.T) {
			r := newCollector(
				t,
				constantLengthsGroup(1),
			)
			r.MinInterval = 0

			xtesting.ExpectPanic(t, func() { r.Acquire() })
		})

		t.Run("it panics if the maximum duty cycle is not above 0", func(t *testing.T) {
			r := newCollector(
				t,
				constantLengthsGroup(1),
			)
			r.MaxDutyCycle = 0

			xtesting.ExpectPanic(t, func() { r.Acquire() })
		})

		t.Run("it panics if the maximum duty cycle is above 1", func(t *testing.T) {
			r := newCollector(
				t,
				constantLengthsGroup(1),
			)
			r.MaxDutyCycle = 1.5

			xtesting.ExpectPanic(t, func() { r.Acquire() })
		})

		t.Run("it panics if two groups report the same metric", func(t *testing.T) {
			r := newCollector(
				t,
				constantLengthsGroup(1),
				constantLengthsGroup(2),
			)

			xtesting.ExpectPanic(t, func() { r.Acquire() })
		})
	})
}
