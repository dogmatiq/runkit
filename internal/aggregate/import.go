package aggregate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/protobuf/envelopepb"
	"github.com/dogmatiq/protobuf/identitypb"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// ErrInstanceExists is returned by [ImportInstance] when the aggregate instance
// already has events.
var ErrInstanceExists = errors.New("aggregate instance already exists")

// ImportInstance records the events of an aggregate instance that were recorded
// outside the engine, and a snapshot of its root, in one transaction.
//
// The envelopes hold the instance's events in the order in which they were
// recorded, and each event must already be applied to root. It records nothing
// if there are no envelopes, and returns [ErrInstanceExists] if the instance
// already has events.
func ImportInstance(
	ctx context.Context,
	engineLogger *slog.Logger,
	db *sql.DB,
	handler *identitypb.Identity,
	instanceID string,
	envelopes []*envelopepb.Envelope,
	root dogma.AggregateRoot,
) error {
	if len(envelopes) == 0 {
		return nil
	}

	snapshot, hasSnapshot := marshalSnapshot(ctx, engineLogger, root)

	return xsql.Transact(
		ctx,
		db,
		func(ctx context.Context, tx *sql.Tx) error {
			if err := createInstance(ctx, tx, handler, instanceID); err != nil {
				return err
			}

			streamID := &uuidpb.UUID{}

			if err := tx.QueryRowContext(
				ctx,
				`SELECT eventstream.acquire_for_write()`,
			).Scan(
				xsql.UUID(streamID),
			); err != nil {
				return fmt.Errorf("unable to acquire event stream: %w", err)
			}

			var next uint64

			for _, env := range envelopes {
				var err error
				next, err = appendEvent(ctx, tx, handler, instanceID, streamID, env)
				if err != nil {
					return err
				}
			}

			var snapshotArg, snapshotOffsetArg any
			if hasSnapshot {
				snapshotArg = snapshot
				snapshotOffsetArg = next - 1
			}

			if err := xsql.ExecOne(
				ctx,
				tx,
				`UPDATE aggregate.instances SET
					stream_id = $3,
					snapshot = $4,
					snapshot_offset = $5
				WHERE handler_key = $1
				AND instance_id = $2`,
				xsql.UUID(handler.GetKey()),
				instanceID,
				xsql.UUID(streamID),
				snapshotArg,
				snapshotOffsetArg,
			); err != nil {
				return fmt.Errorf("unable to bind aggregate instance to event stream: %w", err)
			}

			return nil
		},
	)
}

// createInstance creates the aggregate instance's row, or locks it if it
// exists. It returns [ErrInstanceExists] if the instance already has events.
//
// It waits for any transaction that holds the row, such as one that is handling
// a command for the instance.
func createInstance(
	ctx context.Context,
	tx *sql.Tx,
	handler *identitypb.Identity,
	instanceID string,
) error {
	row := tx.QueryRowContext(
		ctx,
		`INSERT INTO aggregate.instances (
			handler_key,
			instance_id
		) VALUES ($1, $2)
		ON CONFLICT (handler_key, instance_id) DO UPDATE SET
			instance_id = EXCLUDED.instance_id
		RETURNING stream_id IS NOT NULL`,
		xsql.UUID(handler.GetKey()),
		instanceID,
	)

	var hasEvents bool
	if err := row.Scan(&hasEvents); err != nil {
		return fmt.Errorf("unable to lock aggregate instance: %w", err)
	}

	if hasEvents {
		return ErrInstanceExists
	}

	return nil
}

// appendEvent appends the event in env to the end of a stream. It returns the
// offset of the next event appended to the stream.
//
// Each event is appended on its own, because each imported event has its own
// correlation ID.
func appendEvent(
	ctx context.Context,
	tx *sql.Tx,
	handler *identitypb.Identity,
	instanceID string,
	streamID *uuidpb.UUID,
	env *envelopepb.Envelope,
) (uint64, error) {
	var next uint64

	if err := tx.QueryRowContext(
		ctx,
		`SELECT eventstream.append(
			$1,
			$2,
			$3,
			$4,
			ARRAY[ROW($5, $6, $7)::eventstream.event]
		)`,
		xsql.UUID(streamID),
		xsql.UUID(env.GetHeader().GetCorrelationId()),
		xsql.UUID(handler.GetKey()),
		instanceID,
		xsql.UUID(env.GetBody().GetMessageId()),
		xsql.UUID(env.GetBody().GetMessage().GetTypeId()),
		xsql.Envelope(env),
	).Scan(
		&next,
	); err != nil {
		return 0, fmt.Errorf("unable to append event: %w", err)
	}

	return next, nil
}
