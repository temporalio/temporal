package sql

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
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
		return convertSQLError(operation, "failed to start transaction", err)
	}
	err = f(tx)
	if err != nil {
		rollBackErr := tx.Rollback()
		if rollBackErr != nil {
			m.logger.Error("transaction rollback error", tag.Error(rollBackErr))
		}

		return convertTxError(operation, err)
	}
	if err := tx.Commit(); err != nil {
		return convertSQLError(operation, "failed to commit transaction", err)
	}
	return nil
}

// convertTxError converts an error that ended a transaction before its commit.
func convertTxError(operation string, err error) error {
	switch err.(type) {
	case *persistence.ConditionFailedError,
		*persistence.CurrentWorkflowConditionFailedError,
		*persistence.WorkflowConditionFailedError,
		*serviceerror.NamespaceAlreadyExists,
		*persistence.ShardOwnershipLostError,
		*serviceerror.Unavailable,
		*serviceerror.NotFound:
		return err
	default:
		return convertSQLError(operation, "", err)
	}
}

// checkStatement calls check with the error of the statement that db was just given. In a queued
// transaction the statement has not run yet, so check is called once it has been sent.
func checkStatement(db sqlplugin.TableCRUD, err error, check func(err error) error) error {
	if queuedTx, ok := db.(sqlplugin.QueuedTx); ok && err == nil {
		queuedTx.AddCheck(check)
		return nil
	}
	return check(err)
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
