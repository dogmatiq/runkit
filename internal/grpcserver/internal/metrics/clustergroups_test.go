package metrics_test

import (
	"testing"

	. "github.com/dogmatiq/runkit/internal/grpcserver/internal/metrics"
)

func TestClusterGroups(t *testing.T) {
	t.Run("it has a group for each metric of the manifest", func(t *testing.T) {
		// ClusterGroups panics if a metric has no group, so the test fails if
		// it panics.
		if groups := ClusterGroups(nil); len(groups) == 0 {
			t.Fatal("expected groups")
		}
	})
}
