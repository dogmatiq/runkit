package metrics_test

import (
	"slices"
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/internal/metrics"
)

func TestManifest(t *testing.T) {
	lengthName := string(proto.MessageName(new(metricsgrpc.EventStreamLength)))

	t.Run("func Names()", func(t *testing.T) {
		t.Run("it lists the full names of the metrics", func(t *testing.T) {
			if !slices.Contains(ClusterManifest.Names(), lengthName) {
				t.Fatalf("%q is missing from %q", lengthName, ClusterManifest.Names())
			}
		})

		t.Run("it returns a copy of the list", func(t *testing.T) {
			ClusterManifest.Names()[0] = "changed"

			if ClusterManifest.Names()[0] == "changed" {
				t.Fatal("changing the result changed the manifest")
			}
		})
	})

	t.Run("func NewSample()", func(t *testing.T) {
		t.Run("it identifies the metric by its index in the list", func(t *testing.T) {
			value := metricsgrpc.NewEventStreamLengthBuilder().
				WithEventStreamId(uuidpb.Generate()).
				Build()

			sample := ClusterManifest.NewSample([]byte("subject"), value)

			names := ClusterManifest.Names()
			index := sample.GetMetricIndex()

			if int(index) >= len(names) || names[index] != lengthName {
				t.Fatalf("index %d does not lead to %q in %q", index, lengthName, names)
			}

			if got, want := string(sample.GetSubject()), "subject"; got != want {
				t.Fatalf("got subject %q, want %q", got, want)
			}

			var got metricsgrpc.EventStreamLength
			if err := proto.Unmarshal(sample.GetValue(), &got); err != nil {
				t.Fatal(err)
			}

			if !proto.Equal(&got, value) {
				t.Fatalf("got value %v, want %v", &got, value)
			}
		})

		t.Run("it returns a sample with no revision", func(t *testing.T) {
			sample := ClusterManifest.NewSample(nil, new(metricsgrpc.EventStreamLength))

			if len(sample.GetRevision()) != 0 {
				t.Fatalf("got revision %x, want none", sample.GetRevision())
			}
		})

		t.Run("it panics if the message is not a metric of the manifest", func(t *testing.T) {
			xtesting.ExpectPanic(t, func() {
				NodeManifest.NewSample(nil, new(metricsgrpc.EventStreamLength))
			})
		})
	})
}

func TestManifests(t *testing.T) {
	cases := []struct {
		Name     string
		Manifest Manifest
	}{
		{"ClusterManifest", ClusterManifest},
		{"NodeManifest", NodeManifest},
	}

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			t.Run("it lists each metric once", func(t *testing.T) {
				seen := map[string]struct{}{}

				for _, name := range tc.Manifest.Names() {
					if _, ok := seen[name]; ok {
						t.Fatalf("%s is listed twice", name)
					}

					seen[name] = struct{}{}
				}
			})
		})
	}
}
