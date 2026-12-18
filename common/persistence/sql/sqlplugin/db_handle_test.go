package sqlplugin

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
)

// TestDatabaseHandleReconnect tests the reconnection behavior when there are connection errors.
func TestDatabaseHandleReconnect(t *testing.T) {
	testCases := []struct {
		msg                     string        // test description
		numRetries              int           // number of time to try reconnecting
		retryDelay              time.Duration // wait time (in this test) before trying to reconnect
		expectedConnectAttempts int           // expected number of times a connection attempt is made.
	}{
		{"No retries", 0, 0, 1},
		{"Retry once immediately", 1, 0, 1},
		{"Retry many times immediately", 5, 0, 1},
		{"Retry once after session retry interval", 1, sessionRefreshMinInternal + time.Millisecond, 2},
		{"Retry many times with session retry interval", 5, sessionRefreshMinInternal + time.Millisecond, 6},
		{"Retry many times quickly - but collectively exceeding session retry interval. Expect 2 total attempts", 5, sessionRefreshMinInternal/5 + time.Millisecond, 2},
	}

	needsRefreshFunc := func(_ error) bool { return false }

	for _, tc := range testCases {
		t.Run(tc.msg, func(t *testing.T) {
			actualConnectAttemptCount := 0
			connectFunc := func() (*sqlx.DB, error) {
				actualConnectAttemptCount++
				return nil, errTest
			}
			fakeTimeSource := clock.NewEventTimeSource().Update(time.Now())
			dbHandle := NewDatabaseHandle(DbKindUnknown, connectFunc, needsRefreshFunc, log.NewNoopLogger(), metrics.NoopMetricsHandler, fakeTimeSource)
			assert.NotNil(t, dbHandle)

			for i := 0; i < tc.numRetries; i++ {
				fakeTimeSource.Advance(tc.retryDelay)
				db, err := dbHandle.DB()
				assert.Nil(t, db, tc.msg)
				assert.ErrorIs(t, err, DatabaseUnavailableError)
			}
			assert.Equal(t, tc.expectedConnectAttempts, actualConnectAttemptCount, tc.msg)
		})
	}
}

var errTest = errors.New("test")

func TestDatabaseHandleConvertErrorContext(t *testing.T) {
	connects := 0
	connect := func() (*sqlx.DB, error) {
		connects++
		return nil, errTest
	}
	timeSource := clock.NewEventTimeSource().Update(time.Now())
	handle := NewDatabaseHandle(DbKindUnknown, connect, func(error) bool { return false }, log.NewNoopLogger(), metrics.NoopMetricsHandler, timeSource)
	require.Equal(t, 1, connects)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	t.Run("connection error after cancel keeps the pool", func(t *testing.T) {
		timeSource.Advance(sessionRefreshMinInternal + time.Millisecond)
		err := handle.ConvertErrorContext(canceled, driver.ErrBadConn)
		require.ErrorIs(t, err, context.Canceled)
		var unavailable *serviceerror.Unavailable
		require.NotErrorAs(t, err, &unavailable)
		require.Equal(t, 1, connects)
	})

	t.Run("connection error with live context reconnects", func(t *testing.T) {
		timeSource.Advance(sessionRefreshMinInternal + time.Millisecond)
		err := handle.ConvertErrorContext(context.Background(), driver.ErrBadConn)
		var unavailable *serviceerror.Unavailable
		require.ErrorAs(t, err, &unavailable)
		require.Equal(t, 2, connects)
	})

	t.Run("other errors and nil are unchanged", func(t *testing.T) {
		require.ErrorIs(t, handle.ConvertErrorContext(canceled, errTest), errTest)
		require.NoError(t, handle.ConvertErrorContext(canceled, nil))
	})
}
