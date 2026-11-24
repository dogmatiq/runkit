package metrics_test

import (
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xtesting"

	. "github.com/dogmatiq/runkit/internal/grpcserver/internal/metrics"
)

func TestMeasurement(t *testing.T) {
	t.Run("it has no samples at first", func(t *testing.T) {
		if got := NewMeasurement(ClusterManifest).Samples(); len(got) != 0 {
			t.Fatalf("got %v, want no samples", got)
		}
	})

	t.Run("it builds a sample from each report, in order", func(t *testing.T) {
		m := NewMeasurement(ClusterManifest)

		for _, subject := range []string{"a", "b"} {
			m.Observe(
				[]byte(subject),
				metricsgrpc.NewEventStreamLengthBuilder().
					WithEventStreamId(uuidpb.Generate()).
					Build(),
			)
		}

		got := m.Samples()
		if len(got) != 2 {
			t.Fatalf("got %d samples, want 2", len(got))
		}

		for i, want := range []string{"a", "b"} {
			if string(got[i].GetSubject()) != want {
				t.Fatalf("sample %d: got subject %q, want %q", i, got[i].GetSubject(), want)
			}
		}
	})

	t.Run("it panics if the metric is not in the manifest", func(t *testing.T) {
		xtesting.ExpectPanic(t, func() {
			NewMeasurement(NodeManifest).Observe(
				nil,
				new(metricsgrpc.EventStreamLength),
			)
		})
	})

	t.Run("it returns a copy of its samples", func(t *testing.T) {
		m := NewMeasurement(ClusterManifest)
		m.Observe(
			nil,
			new(metricsgrpc.EventStreamLength),
		)

		m.Samples()[0] = nil

		if m.Samples()[0] == nil {
			t.Fatal("changing the result changed the measurement")
		}
	})
}
