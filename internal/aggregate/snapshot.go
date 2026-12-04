package aggregate

import (
	"context"
	"errors"
	"log/slog"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/runkit/internal/x/xerrors"
	"github.com/dogmatiq/runkit/internal/x/xslog"
)

// marshalSnapshot attempts to marshal the aggregate root's state as a binary
// snapshot. It returns false if marshaling is not supported or fails.
func marshalSnapshot(
	ctx context.Context,
	engineLogger *slog.Logger,
	root dogma.AggregateRoot,
) ([]byte, bool) {
	snapshot, err := xerrors.RecoverT(
		func() ([]byte, error) {
			return root.MarshalBinary()
		},
	)
	if err != nil {
		if !errors.Is(err, dogma.ErrNotSupported) {
			engineLogger.ErrorContext(
				ctx,
				"unable to marshal snapshot",
				xslog.Error(err),
			)
		}

		return nil, false
	}

	return snapshot, true
}
