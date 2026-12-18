package sql

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
)

// TODO: Rename all SQL Managers to Stores
type SqlStore struct {
	DB         sqlplugin.DB
	logger     log.Logger
	serializer serialization.Serializer
}

func NewSQLStore(db sqlplugin.DB, logger log.Logger, serializer serialization.Serializer) SqlStore {
	return SqlStore{
		DB:         db,
		logger:     logger,
		serializer: serializer,
	}
}

func (m *SqlStore) GetName() string {
	return m.DB.PluginName()
}

func (m *SqlStore) GetDbName() string {
	return m.DB.DbName()
}

func (m *SqlStore) Close() {
	if m.DB != nil {
		err := m.DB.Close()
		if err != nil {
			m.logger.Error("Error closing SQL database", tag.Error(err))
		}
	}
}

func (m *SqlStore) txExecute(ctx context.Context, operation string, f func(tx sqlplugin.Tx) error) error {
	tx, err := m.DB.BeginTx(ctx)
	if err != nil {
		return convertSQLErrorWithContext(ctx, operation, "failed to start transaction", err)
	}
	err = f(tx)
	if err != nil {
		rollBackErr := tx.Rollback()
		if rollBackErr != nil {
			m.logger.Error("transaction rollback error", tag.Error(rollBackErr))
		}

		switch err.(type) {
		case *persistence.ConditionFailedError,
			*persistence.CurrentWorkflowConditionFailedError,
			*persistence.WorkflowConditionFailedError,
			*serviceerror.NamespaceAlreadyExists,
			*persistence.ShardOwnershipLostError,
			*serviceerror.NotFound:
			return err
		case *serviceerror.Unavailable:
			if ctx.Err() == nil {
				return err
			}
			return convertSQLErrorWithContext(ctx, operation, "", err)
		default:
			return convertSQLErrorWithContext(ctx, operation, "", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return convertSQLErrorWithContext(ctx, operation, "failed to commit transaction", err)
	}
	return nil
}

// convertSQLErrorWithContext is convertSQLError for a failed transaction. If
// the caller's context has ended, the failure is put down to that, because
// drivers don't always say so: lib/pq returns "canceling statement due to user
// request", and Commit returns sql.ErrTxDone once database/sql has rolled the
// tx back.
func convertSQLErrorWithContext(ctx context.Context, operation string, message string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		err = fmt.Errorf("%w: %v", ctxErr, err)
	}
	return convertSQLError(operation, message, err)
}

// convertSQLError maps driver errors to persistence errors. Context cancel and
// deadline must stay unwrap-able so callers can skip retries and error logs on
// shutdown; other errors become Unavailable.
func convertSQLError(operation string, message string, err error) error {
	prefix := operation
	if message != "" {
		prefix = operation + ": " + message
	}
	if common.IsContextCanceledErr(err) || common.IsContextDeadlineExceededErr(err) {
		return fmt.Errorf("%s: %w", prefix, err)
	}
	return serviceerror.NewUnavailablef("%s: %v", prefix, err)
}

func gobSerialize(x any) ([]byte, error) {
	b := bytes.Buffer{}
	e := gob.NewEncoder(&b)
	err := e.Encode(x)
	if err != nil {
		return nil, serviceerror.NewInternalf("Error in serialization: %v", err)
	}
	return b.Bytes(), nil
}

func gobDeserialize(a []byte, x any) error {
	b := bytes.NewBuffer(a)
	d := gob.NewDecoder(b)
	err := d.Decode(x)
	if err != nil {
		return serviceerror.NewInternalf("Error in deserialization: %v", err)
	}
	return nil
}

func serializePageToken(offset int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(offset))
	return b
}

func deserializePageToken(payload []byte) (int64, error) {
	if len(payload) != 8 {
		return 0, fmt.Errorf("invalid token of %v length", len(payload))
	}
	return int64(binary.LittleEndian.Uint64(payload)), nil
}

func serializePageTokenJson[T any](token *T) ([]byte, error) {
	return json.Marshal(token)
}

func deserializePageTokenJson[T any](payload []byte) (*T, error) {
	var token T
	if err := json.Unmarshal(payload, &token); err != nil {
		return nil, err
	}
	return &token, nil
}

func convertCommonErrors(
	operation string,
	err error,
) error {
	if err == sql.ErrNoRows {
		return serviceerror.NewNotFoundf("%v failed. Error: %v ", operation, err)
	}

	return serviceerror.NewUnavailablef("%v operation failed. Error: %v", operation, err)
}
