package metrics_test

import (
	"context"
	"errors"
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
)

func TestGroup(t *testing.T) {
	lengthName := string(proto.MessageName(new(metricsgrpc.EventStreamLength)))

	t.Run("func NewGroup()", func(t *testing.T) {
		t.Run("it panics if the manifest lacks a name", func(t *testing.T) {
			xtesting.ExpectPanic(t, func() {
				NewGroup(
					NodeManifest,
					func(context.Context, *Measurement) error { return nil },
					lengthName,
				)
			})
		})
	})

	t.Run("func Measure()", func(t *testing.T) {
		t.Run("it returns a measurement of what the check reports", func(t *testing.T) {
			var zero SampleSet

			group := NewGroup(
				ClusterManifest,
				func(_ context.Context, m *Measurement) error {
					m.Report(
						metricsgrpc.NewEventStreamLengthBuilder().
							WithSubject(subjectOf(1)).
							WithWatermark(10).
							Build(),
					)
					return nil
				},
				lengthName,
			)

			m, err := group.Measure(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			next, _ := zero.AfterMeasuring(m)

			count := 0
			for message := range next.ChangesSince(zero) {
				if !message.GetSample().HasEventStreamLength() {
					t.Fatalf("unexpected sample: %v", message)
				}

				count++
			}

			if count != 1 {
				t.Fatalf("got %d samples, want 1", count)
			}
		})

		t.Run("it passes the context to the check", func(t *testing.T) {
			type key struct{}
			want := context.WithValue(t.Context(), key{}, "value")

			group := NewGroup(
				ClusterManifest,
				func(ctx context.Context, _ *Measurement) error {
					if ctx.Value(key{}) != "value" {
						t.Fatal("the check did not receive the context")
					}

					return nil
				},
				lengthName,
			)

			if _, err := group.Measure(want); err != nil {
				t.Fatal(err)
			}
		})

		t.Run("it returns the error of the check, and no measurement", func(t *testing.T) {
			want := errors.New("<error>")

			group := NewGroup(
				ClusterManifest,
				func(context.Context, *Measurement) error { return want },
				lengthName,
			)

			m, err := group.Measure(t.Context())
			if err != want {
				t.Fatalf("got %v, want %v", err, want)
			}

			if m != nil {
				t.Fatal("expected no measurement")
			}
		})

		t.Run("it makes a measurement that rejects a metric outside the group", func(t *testing.T) {
			group := NewGroup(
				ClusterManifest,
				func(_ context.Context, m *Measurement) error {
					xtesting.ExpectPanic(t, func() {
						m.Report(
							metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
								WithSubject(
									metricsgrpc.NewHandlerEventStreamSubjectBuilder().
										WithHandlerKey(uuidOf(1)).
										WithEventStreamId(uuidOf(2)).
										Build(),
								).
								WithCurrentCount(1).
								Build(),
						)
					})

					return nil
				},
				lengthName,
			)

			if _, err := group.Measure(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	})
}
