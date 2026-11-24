package metrics_test

import (
	"bytes"
	"context"
	"iter"
	"maps"
	"slices"
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/internal/metrics"
)

func TestSnapshot(t *testing.T) {
	var (
		zero        Snapshot
		lengthName  = string(proto.MessageName(new(metricsgrpc.EventStreamLength)))
		bindingName = string(proto.MessageName(new(metricsgrpc.AggregateInstanceEventStreamBindings)))
	)

	// newMeasurement returns a measurement of a group that reports both metrics.
	newMeasurement := func() *Measurement {
		group := NewGroup(
			ClusterManifest,
			func(context.Context, *Measurement) error { return nil },
			lengthName,
			bindingName,
		)

		m, err := group.Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		return m
	}

	// observeLength reports a length for the given subject.
	observeLength := func(m *Measurement, subject string, watermark uint64) {
		value := metricsgrpc.NewEventStreamLengthBuilder().
			WithWatermark(watermark).
			Build()

		m.Observe([]byte(subject), value)
	}

	// observeBindings reports a count of bindings for the given subject.
	observeBindings := func(m *Measurement, subject string, count uint64) {
		value := metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
			WithCurrentCount(count).
			Build()

		m.Observe([]byte(subject), value)
	}

	// samplesOf returns the samples among the given messages, by subject.
	samplesOf := func(
		messages iter.Seq[*metricsgrpc.WatchMetricsResponse],
	) map[string]*metricsgrpc.WatchMetricsResponse_Sample {
		got := map[string]*metricsgrpc.WatchMetricsResponse_Sample{}

		for m := range messages {
			if s := m.GetSample(); s != nil {
				got[string(s.GetSubject())] = s
			}
		}

		return got
	}

	// tombstonesOf returns the tombstones among the given messages, by subject.
	tombstonesOf := func(
		messages iter.Seq[*metricsgrpc.WatchMetricsResponse],
	) map[string]*metricsgrpc.WatchMetricsResponse_Tombstone {
		got := map[string]*metricsgrpc.WatchMetricsResponse_Tombstone{}

		for m := range messages {
			if ts := m.GetTombstone(); ts != nil {
				got[string(ts.GetSubject())] = ts
			}
		}

		return got
	}

	expectSamples := func(
		t testing.TB,
		messages iter.Seq[*metricsgrpc.WatchMetricsResponse],
		want ...string,
	) {
		t.Helper()

		if got := slices.Sorted(maps.Keys(samplesOf(messages))); !slices.Equal(got, want) {
			t.Fatalf("got samples of %q, want %q", got, want)
		}
	}

	expectTombstones := func(
		t testing.TB,
		messages iter.Seq[*metricsgrpc.WatchMetricsResponse],
		want ...string,
	) {
		t.Helper()

		if got := slices.Sorted(maps.Keys(tombstonesOf(messages))); !slices.Equal(got, want) {
			t.Fatalf("got tombstones of %q, want %q", got, want)
		}
	}

	expectNoChanges := func(
		t testing.TB,
		messages iter.Seq[*metricsgrpc.WatchMetricsResponse],
	) {
		t.Helper()

		for range messages {
			t.Fatal("unexpected change")
		}
	}

	// expectRevisionAbove fails the test unless the revision is a valid revision
	// that is greater than the other one.
	expectRevisionAbove := func(t testing.TB, revision, other []byte) {
		t.Helper()

		if len(revision) != 8 {
			t.Fatalf("got a revision of %d bytes, want 8", len(revision))
		}

		if bytes.Compare(revision, other) <= 0 {
			t.Fatalf("revision %x is not above %x", revision, other)
		}
	}

	t.Run("func AfterMeasuring()", func(t *testing.T) {
		t.Run("it gives the new samples a revision that grows with each snapshot", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)

			first, changed := zero.AfterMeasuring(m1)
			if !changed {
				t.Fatal("expected a change")
			}

			m2 := newMeasurement()
			observeLength(m2, "a", 1)
			observeLength(m2, "b", 2)

			second, _ := first.AfterMeasuring(m2)

			a := samplesOf(first.ChangesSince(zero))["a"]
			b := samplesOf(second.ChangesSince(first))["b"]

			expectRevisionAbove(t, a.GetRevision(), nil)
			expectRevisionAbove(t, b.GetRevision(), a.GetRevision())
		})

		t.Run("it raises each revision above the previous one, however quickly the snapshots follow", func(t *testing.T) {
			var (
				snapshot Snapshot
				previous []byte
			)

			for i := range 1000 {
				m := newMeasurement()
				observeLength(m, "a", uint64(i))

				next, _ := snapshot.AfterMeasuring(m)
				current := samplesOf(next.ChangesSince(snapshot))["a"].GetRevision()

				expectRevisionAbove(t, current, previous)

				snapshot = next
				previous = current
			}
		})

		t.Run("it keeps the snapshot's sample when the value is the same", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)

			first, _ := zero.AfterMeasuring(m1)

			m2 := newMeasurement()
			observeLength(m2, "a", 1)

			next, changed := first.AfterMeasuring(m2)
			if changed {
				t.Fatal("unexpected change")
			}

			expectNoChanges(t, next.ChangesSince(first))
		})

		t.Run("it replaces a sample that has a different value", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)

			first, _ := zero.AfterMeasuring(m1)

			m2 := newMeasurement()
			observeLength(m2, "a", 2)

			next, changed := first.AfterMeasuring(m2)
			if !changed {
				t.Fatal("expected a change")
			}

			old := samplesOf(first.ChangesSince(zero))["a"]
			replacement := samplesOf(next.ChangesSince(first))["a"]

			expectRevisionAbove(t, replacement.GetRevision(), old.GetRevision())
		})

		t.Run("it leaves out a subject that the measurement lacks", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)
			observeLength(m1, "b", 2)

			first, _ := zero.AfterMeasuring(m1)

			m2 := newMeasurement()
			observeLength(m2, "b", 2)

			next, changed := first.AfterMeasuring(m2)
			if !changed {
				t.Fatal("expected a change")
			}

			expectTombstones(t, next.ChangesSince(first), "a")
		})

		t.Run("it leaves out every subject when the measurement is empty", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)

			first, _ := zero.AfterMeasuring(m1)

			next, changed := first.AfterMeasuring(newMeasurement())
			if !changed {
				t.Fatal("expected a change")
			}

			expectNoChanges(t, next.ChangesSince(zero))
		})
	})

	t.Run("func ChangesSince()", func(t *testing.T) {
		t.Run("it returns a sample for every sample when the earlier snapshot is the zero value", func(t *testing.T) {
			m := newMeasurement()
			observeLength(m, "a", 1)
			observeLength(m, "b", 2)

			next, _ := zero.AfterMeasuring(m)

			expectSamples(t, next.ChangesSince(zero), "a", "b")
			expectTombstones(t, next.ChangesSince(zero))
		})

		t.Run("it returns a sample only for the samples that are new or replaced", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)
			observeLength(m1, "b", 2)

			first, _ := zero.AfterMeasuring(m1)

			m2 := newMeasurement()
			observeLength(m2, "a", 1)
			observeLength(m2, "b", 3)
			observeLength(m2, "c", 4)

			next, _ := first.AfterMeasuring(m2)

			expectSamples(t, next.ChangesSince(first), "b", "c")
		})

		t.Run("it returns a tombstone with the metric and subject of each sample that the snapshot leaves out", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)
			observeBindings(m1, "b", 2)

			first, _ := zero.AfterMeasuring(m1)

			next, _ := first.AfterMeasuring(newMeasurement())

			got := tombstonesOf(next.ChangesSince(first))
			names := ClusterManifest.Names()

			if len(got) != 2 {
				t.Fatalf("got %d tombstones, want 2", len(got))
			}

			if name := names[got["a"].GetMetricIndex()]; name != lengthName {
				t.Fatalf("subject a: got metric %q, want %q", name, lengthName)
			}

			if name := names[got["b"].GetMetricIndex()]; name != bindingName {
				t.Fatalf("subject b: got metric %q, want %q", name, bindingName)
			}
		})

		t.Run("it gives each tombstone a revision above that of the sample that the snapshot leaves out", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)

			first, _ := zero.AfterMeasuring(m1)

			next, _ := first.AfterMeasuring(newMeasurement())

			dropped := samplesOf(first.ChangesSince(zero))["a"]
			tombstone := tombstonesOf(next.ChangesSince(first))["a"]

			expectRevisionAbove(t, tombstone.GetRevision(), dropped.GetRevision())
		})

		t.Run("it returns no message for a subject that came and went between the snapshots", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)

			middle, _ := zero.AfterMeasuring(m1)

			last, _ := middle.AfterMeasuring(newMeasurement())

			expectNoChanges(t, last.ChangesSince(zero))
		})
	})
}
