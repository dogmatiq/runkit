package metrics_test

import (
	"slices"
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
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
