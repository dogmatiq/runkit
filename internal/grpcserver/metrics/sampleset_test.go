package metrics_test

import (
	"bytes"
	"context"
	"iter"
	"maps"
	"slices"
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
)

func TestSampleSet(t *testing.T) {
	var (
		zero        SampleSet
		lengthName  = string(proto.MessageName(new(metricsgrpc.EventStreamLength)))
		bindingName = string(proto.MessageName(new(metricsgrpc.AggregateInstanceEventStreamBindings)))
	)

	// newMeasurementOf returns a measurement of a group that reports the metrics
	// with the given names.
	newMeasurementOf := func(metrics ...string) *Measurement {
		group := NewGroup(
			ClusterManifest,
			func(context.Context, *Measurement) error { return nil },
			metrics...,
		)

		m, err := group.Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		return m
	}

	// newMeasurement returns a measurement of a group that reports both metrics.
	newMeasurement := func() *Measurement {
		return newMeasurementOf(lengthName, bindingName)
	}

	// observeLength reports a length for the event stream that the label names.
	observeLength := func(m *Measurement, label string, watermark uint64) {
		m.Report(
			metricsgrpc.NewEventStreamLengthBuilder().
				WithSubject(
					metricsgrpc.NewEventStreamSubjectBuilder().
						WithEventStreamId(uuidOf(label[0])).
						Build(),
				).
				WithWatermark(watermark).
				Build(),
		)
	}

	// observeBindings reports a count of bindings for the event stream that the
	// label names.
	observeBindings := func(m *Measurement, label string, count uint64) {
		m.Report(
			metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
				WithSubject(
					metricsgrpc.NewHandlerEventStreamSubjectBuilder().
						WithHandlerKey(uuidOf('h')).
						WithEventStreamId(uuidOf(label[0])).
						Build(),
				).
				WithCurrentCount(count).
				Build(),
		)
	}

	// samplesOf returns the samples that have a value among the given messages,
	// by the label of the event stream.
	samplesOf := func(
		messages iter.Seq[*metricsgrpc.WatchMetricsResponse],
	) map[string]*metricsgrpc.WatchMetricsResponse_Sample {
		got := map[string]*metricsgrpc.WatchMetricsResponse_Sample{}

		for m := range messages {
			if s := m.GetSample(); s != nil && hasValue(s) {
				got[labelOf(s)] = s
			}
		}

		return got
	}

	// tombstonesOf returns the tombstones among the given messages, by the label
	// of the event stream. A tombstone is a sample with no value.
	tombstonesOf := func(
		messages iter.Seq[*metricsgrpc.WatchMetricsResponse],
	) map[string]*metricsgrpc.WatchMetricsResponse_Sample {
		got := map[string]*metricsgrpc.WatchMetricsResponse_Sample{}

		for m := range messages {
			if s := m.GetSample(); s != nil && !hasValue(s) {
				got[labelOf(s)] = s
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
		t.Run("it gives the new samples a revision that grows with each sample set", func(t *testing.T) {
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

		t.Run("it raises each revision above the previous one, however quickly the sample sets follow", func(t *testing.T) {
			var (
				sampleSet SampleSet
				previous  []byte
			)

			for i := range 1000 {
				m := newMeasurement()
				observeLength(m, "a", uint64(i))

				next, _ := sampleSet.AfterMeasuring(m)
				current := samplesOf(next.ChangesSince(sampleSet))["a"].GetRevision()

				expectRevisionAbove(t, current, previous)

				sampleSet = next
				previous = current
			}
		})

		t.Run("it keeps the sample set's sample when the value is the same", func(t *testing.T) {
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
		t.Run("it returns a sample for every sample when the earlier sample set is the zero value", func(t *testing.T) {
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

		t.Run("it returns a tombstone with the metric and subject of each sample that the sample set leaves out", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)
			observeBindings(m1, "b", 2)

			first, _ := zero.AfterMeasuring(m1)

			next, _ := first.AfterMeasuring(newMeasurement())

			got := tombstonesOf(next.ChangesSince(first))

			if len(got) != 2 {
				t.Fatalf("got %d tombstones, want 2", len(got))
			}

			if name := metricNameOf(got["a"]); name != lengthName {
				t.Fatalf("subject a: got metric %q, want %q", name, lengthName)
			}

			if name := metricNameOf(got["b"]); name != bindingName {
				t.Fatalf("subject b: got metric %q, want %q", name, bindingName)
			}
		})

		t.Run("it gives each tombstone a revision above that of the sample that the sample set leaves out", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)

			first, _ := zero.AfterMeasuring(m1)

			next, _ := first.AfterMeasuring(newMeasurement())

			dropped := samplesOf(first.ChangesSince(zero))["a"]
			tombstone := tombstonesOf(next.ChangesSince(first))["a"]

			expectRevisionAbove(t, tombstone.GetRevision(), dropped.GetRevision())
		})

		t.Run("it returns no message for a subject that came and went between the sample sets", func(t *testing.T) {
			m1 := newMeasurement()
			observeLength(m1, "a", 1)

			middle, _ := zero.AfterMeasuring(m1)

			last, _ := middle.AfterMeasuring(newMeasurement())

			expectNoChanges(t, last.ChangesSince(zero))
		})
	})

	t.Run("func Merge()", func(t *testing.T) {
		// lengths and bindings return a sample set of one group's samples, for each
		// of the two groups.
		lengths := func(previous SampleSet, subjects ...string) SampleSet {
			m := newMeasurementOf(lengthName)
			for _, subject := range subjects {
				observeLength(m, subject, 1)
			}

			next, _ := previous.AfterMeasuring(m)
			return next
		}

		bindings := func(previous SampleSet, count uint64, subjects ...string) SampleSet {
			m := newMeasurementOf(bindingName)
			for _, subject := range subjects {
				observeBindings(m, subject, count)
			}

			next, _ := previous.AfterMeasuring(m)
			return next
		}

		t.Run("it has the samples of every sample set", func(t *testing.T) {
			merged := Merge(lengths(zero, "a"), bindings(zero, 1, "b"))

			expectSamples(t, merged.ChangesSince(zero), "a", "b")
		})

		t.Run("it has no samples when it is given no sample sets", func(t *testing.T) {
			expectNoChanges(t, Merge().ChangesSince(zero))
		})

		t.Run("it reports no change for the samples held by both merges", func(t *testing.T) {
			l := lengths(zero, "a")
			b1 := bindings(zero, 1, "b")
			b2 := bindings(b1, 2, "b")

			expectSamples(t, Merge(l, b2).ChangesSince(Merge(l, b1)), "b")
		})

		t.Run("it gives a tombstone a revision above that of its sample", func(t *testing.T) {
			l := lengths(zero, "a")
			b1 := bindings(zero, 1, "b")
			b2 := bindings(b1, 1)

			// Merge the sample sets in either order, so that the one with the
			// highest revision is first in one merge and last in the other.
			before := Merge(l, b1)
			dropped := samplesOf(before.ChangesSince(zero))["b"]

			for _, after := range []SampleSet{Merge(l, b2), Merge(b2, l)} {
				tombstone := tombstonesOf(after.ChangesSince(before))["b"]

				expectRevisionAbove(t, tombstone.GetRevision(), dropped.GetRevision())
			}
		})

		t.Run("it panics if two sample sets have a sample of the same metric and subject", func(t *testing.T) {
			xtesting.ExpectPanic(t, func() {
				Merge(lengths(zero, "a"), lengths(zero, "a"))
			})
		})
	})
}
