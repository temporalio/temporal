//go:build darwin || linux

package tests

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	sdkactivity "go.temporal.io/sdk/activity"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/collection"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/emptypb"
)

// TestCollectionHelloCost is an opt-in comparison. Run each subtest in its own process.
func TestCollectionHelloCost(t *testing.T) {
	t.Parallel()
	if os.Getenv("TEMPORAL_COLLECTION_COST") != "1" {
		t.Skip("set TEMPORAL_COLLECTION_COST=1 to run the local Collection comparison")
	}
	var items []string
	for _, name := range []string{"Ada", "Ravi", "Maya", "Zoë", "Kaito", "Amara", "Lina", "Mateo", "Nora", "Samir"} {
		for _, city := range []string{"Lima", "Oslo", "São Paulo", "Nairobi", "Tokyo", "Seoul", "Pune", "Accra", "Montréal", "Lisbon"} {
			items = append(items, name+" in "+city)
		}
	}
	count := len(items)
	for _, mode := range []string{"saa", "collection"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			env := testcore.NewEnv(t,
				testcore.WithDedicatedCluster(),
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(activity.Enabled, true),
			)
			host := env.GetTestCluster().Host()
			ctx, err := host.ChasmContext(t.Context())
			require.NoError(t, err)
			tv := testvars.New(t)
			queue := tv.TaskQueue().GetName()
			ns := env.Namespace().String()
			nsID := env.NamespaceID().String()
			var sink sync.Map
			hello := func(i int64, item string) { sink.Store(i, "Hello, "+item+"!") }
			sdk := env.SdkClient()
			w := worker.New(sdk, queue, worker.Options{})
			w.RegisterActivityWithOptions(func(i int64, item string) error {
				hello(i, item)
				return nil
			}, sdkactivity.RegisterOptions{Name: "Hello"})
			w.RegisterActivityWithOptions(func(ctx context.Context, start, end int64, inputs []string) error {
				if int64(len(inputs)) != end-start {
					return errors.New("greeting inputs must cover the collection range")
				}
				info := sdkactivity.GetInfo(ctx)
				key := chasm.ExecutionKey{NamespaceID: nsID, BusinessID: info.ActivityID, RunID: info.ActivityRunID}
				engineCtx, err := host.ChasmContext(ctx)
				if err != nil {
					return err
				}
				progress, err := collection.ReadProgress(engineCtx, key)
				if err != nil {
					return err
				}
				next := progress.Chunk.GetNextIndex()
				for i := next; i < end; i++ {
					hello(i, inputs[i-start])
				}
				return collection.ReportProgress(engineCtx, key, next, end, nil)
			}, sdkactivity.RegisterOptions{Name: "HelloRange"})
			require.NoError(t, w.Start())
			t.Cleanup(w.Stop)

			query := &chasm.ListExecutionsRequest{NamespaceName: ns, PageSize: count + 1}
			// Warm up the worker and SQLite before capturing the measurement window.
			warmup, err := sdk.ExecuteActivity(ctx, sdkclient.StartActivityOptions{
				ID: "warmup", TaskQueue: queue, ScheduleToCloseTimeout: 30 * time.Second,
			}, "Hello", int64(-1), "warmup")
			require.NoError(t, err)
			require.NoError(t, warmup.Get(ctx, nil))
			awaitHelloVisibility[*activity.Activity](ctx, t, query, 1)

			var cpuBefore, cpuAfter unix.Rusage
			var heapBefore, heapAfter runtime.MemStats
			require.NoError(t, unix.Getrusage(unix.RUSAGE_SELF, &cpuBefore))
			runtime.ReadMemStats(&heapBefore)
			capture := env.StartGlobalMetricCapture()
			start := time.Now()
			if mode == "saa" {
				for i, item := range items {
					_, err := sdk.ExecuteActivity(ctx, sdkclient.StartActivityOptions{
						ID:                     fmt.Sprintf("hello-%d", i),
						TaskQueue:              queue,
						ScheduleToCloseTimeout: 30 * time.Second,
						RetryPolicy:            &temporal.RetryPolicy{MaximumAttempts: 1},
					}, "Hello", int64(i), item)
					require.NoError(t, err)
				}
			} else {
				input, err := payloads.Encode(items)
				require.NoError(t, err)
				_, err = collection.Start(ctx, collection.StartRequest{
					NamespaceID:            nsID,
					CollectionID:           tv.Any().String(),
					RequestID:              tv.RequestID(),
					ActivityType:           "HelloRange",
					TaskQueue:              queue,
					ScheduleToCloseTimeout: 30 * time.Second,
					RetryPolicy:            &commonpb.RetryPolicy{MaximumAttempts: 1},
					EndIndex:               int64(count),
					Input:                  input,
				})
				require.NoError(t, err)
			}
			admission := time.Since(start)
			if mode == "saa" {
				awaitHelloVisibility[*activity.Activity](ctx, t, query, count+1)
			} else {
				awaitHelloVisibility[*collection.Collection](ctx, t, query, 1)
			}
			elapsed := time.Since(start)
			require.NoError(t, unix.Getrusage(unix.RUSAGE_SELF, &cpuAfter))
			runtime.ReadMemStats(&heapAfter)
			for i, item := range items {
				got, ok := sink.Load(int64(i))
				require.True(t, ok)
				require.Equal(t, "Hello, "+item+"!", got)
			}

			cpu := time.Duration(cpuAfter.Utime.Nano() - cpuBefore.Utime.Nano() + cpuAfter.Stime.Nano() - cpuBefore.Stime.Nano())
			t.Logf("cost mode=%s admission_ms=%.3f visible_ms=%.3f cpu_ms=%.3f heap_allocated_bytes=%d heap_live_delta_bytes=%d max_rss=%d",
				mode, admission.Seconds()*1000, elapsed.Seconds()*1000, cpu.Seconds()*1000,
				heapAfter.TotalAlloc-heapBefore.TotalAlloc, int64(heapAfter.HeapAlloc)-int64(heapBefore.HeapAlloc), cpuAfter.Maxrss)
			for _, name := range []string{metrics.PersistenceRequests.Name(), metrics.VisibilityPersistenceRequests.Name(), metrics.ServiceRequests.Name()} {
				operations := make(map[string]int64)
				for _, record := range capture.Metric(name) {
					value, ok := record.Value.(int64)
					require.True(t, ok, "unexpected %s counter value %T", name, record.Value)
					key := record.Tags[metrics.OperationTagName]
					if role := record.Tags[metrics.ServiceRoleTagName]; role != "" && name == metrics.ServiceRequests.Name() {
						key = role + "/" + key
					}
					operations[key] += value
				}
				t.Logf("cost mode=%s %s=%v", mode, name, operations)
			}
		})
	}
}

func awaitHelloVisibility[C chasm.Component](ctx context.Context, t *testing.T, query *chasm.ListExecutionsRequest, want int) {
	t.Helper()
	await.Require(ctx, t, func(t *await.T) {
		response, err := chasm.ListExecutions[C, *emptypb.Empty](t.Context(), query)
		require.NoError(t, err)
		require.Len(t, response.Executions, want)
		for _, execution := range response.Executions {
			require.False(t, execution.CloseTime.IsZero())
		}
	}, 15*time.Second, 10*time.Millisecond)
}
