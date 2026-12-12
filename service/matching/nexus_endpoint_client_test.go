package matching

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	hlc "go.temporal.io/server/common/clock/hybrid_logical_clock"
	"go.temporal.io/server/common/dynamicconfig"
	p "go.temporal.io/server/common/persistence"
	"google.golang.org/protobuf/proto"
)

// fakeNexusEndpointStore is an in-memory p.NexusEndpointManager that mimics the table version and paging semantics of
// the real persistence implementations. Like them, it does not enforce unique endpoint names.
type fakeNexusEndpointStore struct {
	tableVersion int64
	entries      map[string]*persistencespb.NexusEndpointEntry

	listCalls int
	// listConflicts is the number of upcoming ListNexusEndpoints calls that fail with a table version conflict.
	listConflicts int
	// writeErr is returned by the next write call, then cleared.
	writeErr error
}

func newFakeNexusEndpointStore() *fakeNexusEndpointStore {
	return &fakeNexusEndpointStore{entries: make(map[string]*persistencespb.NexusEndpointEntry)}
}

func (f *fakeNexusEndpointStore) GetName() string { return "fake" }

func (f *fakeNexusEndpointStore) Close() {}

func (f *fakeNexusEndpointStore) GetNexusEndpoint(
	context.Context,
	*p.GetNexusEndpointRequest,
) (*persistencespb.NexusEndpointEntry, error) {
	return nil, errors.New("not used by nexusEndpointClient")
}

func (f *fakeNexusEndpointStore) ListNexusEndpoints(
	_ context.Context,
	request *p.ListNexusEndpointsRequest,
) (*p.ListNexusEndpointsResponse, error) {
	f.listCalls++
	if f.listConflicts > 0 {
		f.listConflicts--
		return &p.ListNexusEndpointsResponse{TableVersion: f.tableVersion}, p.ErrNexusTableVersionConflict
	}
	if request.LastKnownTableVersion != 0 && request.LastKnownTableVersion != f.tableVersion {
		return &p.ListNexusEndpointsResponse{TableVersion: f.tableVersion}, p.ErrNexusTableVersionConflict
	}

	ids := make([]string, 0, len(f.entries))
	for id := range f.entries {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	start := 0
	if len(request.NextPageToken) > 0 {
		start = len(ids)
		for i, id := range ids {
			if id > string(request.NextPageToken) {
				start = i
				break
			}
		}
	}
	end := min(start+request.PageSize, len(ids))

	resp := &p.ListNexusEndpointsResponse{TableVersion: f.tableVersion}
	for _, id := range ids[start:end] {
		resp.Entries = append(resp.Entries, proto.Clone(f.entries[id]).(*persistencespb.NexusEndpointEntry))
	}
	if end < len(ids) {
		resp.NextPageToken = []byte(ids[end-1])
	}
	return resp, nil
}

func (f *fakeNexusEndpointStore) CreateOrUpdateNexusEndpoint(
	_ context.Context,
	request *p.CreateOrUpdateNexusEndpointRequest,
) (*p.CreateOrUpdateNexusEndpointResponse, error) {
	if err := f.writeErr; err != nil {
		f.writeErr = nil
		return nil, err
	}
	if request.LastKnownTableVersion != f.tableVersion {
		return nil, p.ErrNexusTableVersionConflict
	}
	stored := proto.Clone(request.Entry).(*persistencespb.NexusEndpointEntry)
	stored.Version = request.Entry.Version + 1
	f.entries[stored.Id] = stored
	f.tableVersion++
	return &p.CreateOrUpdateNexusEndpointResponse{Version: stored.Version}, nil
}

func (f *fakeNexusEndpointStore) DeleteNexusEndpoint(
	_ context.Context,
	request *p.DeleteNexusEndpointRequest,
) error {
	if err := f.writeErr; err != nil {
		f.writeErr = nil
		return err
	}
	if request.LastKnownTableVersion != f.tableVersion {
		return p.ErrNexusTableVersionConflict
	}
	delete(f.entries, request.ID)
	f.tableVersion++
	return nil
}

type nexusEndpointClientTestEnv struct {
	store      *fakeNexusEndpointStore
	client     *nexusEndpointClient
	timeSource *clock.EventTimeSource
}

func newNexusEndpointClientTestEnv() *nexusEndpointClientTestEnv {
	store := newFakeNexusEndpointStore()
	return &nexusEndpointClientTestEnv{
		store:      store,
		client:     newEndpointClient(dynamicconfig.GetDurationPropertyFn(time.Minute), store),
		timeSource: clock.NewEventTimeSource().Update(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
	}
}

func nexusEndpointSpec(name string) *persistencespb.NexusEndpointSpec {
	return &persistencespb.NexusEndpointSpec{Name: name}
}

func (e *nexusEndpointClientTestEnv) create(t *testing.T, name string) *persistencespb.NexusEndpointEntry {
	t.Helper()
	resp, err := e.client.CreateNexusEndpoint(t.Context(), &internalCreateNexusEndpointRequest{
		spec:       nexusEndpointSpec(name),
		clusterID:  1,
		timeSource: e.timeSource,
	})
	require.NoError(t, err)
	return resp.Entry
}

func (e *nexusEndpointClientTestEnv) update(
	t *testing.T,
	endpoint *persistencespb.NexusEndpointEntry,
	name string,
) (*matchingservice.UpdateNexusEndpointResponse, error) {
	return e.client.UpdateNexusEndpoint(t.Context(), &internalUpdateNexusEndpointRequest{
		endpointID: endpoint.Id,
		version:    endpoint.Version,
		spec:       nexusEndpointSpec(name),
		clusterID:  1,
		timeSource: e.timeSource,
	})
}

// addDuplicateNamedEndpoints puts two endpoints with the same name in persistence, as an earlier version of the client
// could. They are loaded in ID order, so the name index ends up pointing at "id-b".
func (e *nexusEndpointClientTestEnv) addDuplicateNamedEndpoints(name string) {
	for _, id := range []string{"id-a", "id-b"} {
		e.store.entries[id] = &persistencespb.NexusEndpointEntry{
			Id:       id,
			Version:  1,
			Endpoint: &persistencespb.NexusEndpoint{Clock: hlc.Zero(1), Spec: nexusEndpointSpec(name)},
		}
	}
	e.store.tableVersion = 2
}

// listedNames returns the sorted names of all endpoints that the client lists.
func (e *nexusEndpointClientTestEnv) listedNames(t *testing.T) []string {
	t.Helper()
	resp, _, err := e.client.ListNexusEndpoints(t.Context(), &matchingservice.ListNexusEndpointsRequest{PageSize: 1000})
	require.NoError(t, err)
	names := make([]string, 0, len(resp.Entries))
	for _, entry := range resp.Entries {
		names = append(names, entry.Endpoint.Spec.Name)
	}
	slices.Sort(names)
	return names
}

func TestNexusEndpointClient_Create(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name      string
		setup     func(t *testing.T, env *nexusEndpointClientTestEnv)
		createAs  string
		wantErr   func(*testing.T, error)
		wantNames []string
	}{
		{
			name:      "new name",
			setup:     func(t *testing.T, env *nexusEndpointClientTestEnv) { env.create(t, "other") },
			createAs:  "new",
			wantNames: []string{"new", "other"},
		},
		{
			name:      "name already registered",
			setup:     func(t *testing.T, env *nexusEndpointClientTestEnv) { env.create(t, "taken") },
			createAs:  "taken",
			wantErr:   requireAlreadyExists,
			wantNames: []string{"taken"},
		},
		{
			name: "name freed by delete",
			setup: func(t *testing.T, env *nexusEndpointClientTestEnv) {
				endpoint := env.create(t, "freed")
				_, err := env.client.DeleteNexusEndpoint(t.Context(), &matchingservice.DeleteNexusEndpointRequest{Id: endpoint.Id})
				require.NoError(t, err)
			},
			createAs:  "freed",
			wantNames: []string{"freed"},
		},
		{
			name: "name freed by rename",
			setup: func(t *testing.T, env *nexusEndpointClientTestEnv) {
				endpoint := env.create(t, "before")
				_, err := env.update(t, endpoint, "after")
				require.NoError(t, err)
			},
			createAs:  "before",
			wantNames: []string{"after", "before"},
		},
		{
			name: "persistence error leaves the name unused",
			setup: func(t *testing.T, env *nexusEndpointClientTestEnv) {
				env.create(t, "other")
				env.store.writeErr = errors.New("persistence failure")
			},
			createAs:  "new",
			wantErr:   requirePersistenceFailure,
			wantNames: []string{"other"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newNexusEndpointClientTestEnv()
			tc.setup(t, env)

			_, err := env.client.CreateNexusEndpoint(t.Context(), &internalCreateNexusEndpointRequest{
				spec:       nexusEndpointSpec(tc.createAs),
				clusterID:  1,
				timeSource: env.timeSource,
			})
			requireNexusEndpointErr(t, tc.wantErr, err)
			require.Equal(t, tc.wantNames, env.listedNames(t))
		})
	}
}

func TestNexusEndpointClient_Update(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name string
		// run performs the update under test and returns its error.
		run       func(t *testing.T, env *nexusEndpointClientTestEnv) error
		wantErr   func(*testing.T, error)
		wantNames []string
	}{
		{
			name: "rename frees the previous name",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				endpoint := env.create(t, "before")
				_, err := env.update(t, endpoint, "after")
				if err != nil {
					return err
				}
				// The previous name can be registered again.
				_, err = env.client.CreateNexusEndpoint(t.Context(), &internalCreateNexusEndpointRequest{
					spec:       nexusEndpointSpec("before"),
					clusterID:  1,
					timeSource: env.timeSource,
				})
				return err
			},
			wantNames: []string{"after", "before"},
		},
		{
			name: "rename onto a name used by another endpoint",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				env.create(t, "taken")
				endpoint := env.create(t, "mine")
				_, err := env.update(t, endpoint, "taken")
				return err
			},
			wantErr:   requireAlreadyExists,
			wantNames: []string{"mine", "taken"},
		},
		{
			name: "update keeping the same name",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				endpoint := env.create(t, "same")
				_, err := env.update(t, endpoint, "same")
				return err
			},
			wantNames: []string{"same"},
		},
		{
			name: "same name stays reserved after update",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				endpoint := env.create(t, "same")
				if _, err := env.update(t, endpoint, "same"); err != nil {
					return err
				}
				_, err := env.client.CreateNexusEndpoint(t.Context(), &internalCreateNexusEndpointRequest{
					spec:       nexusEndpointSpec("same"),
					clusterID:  1,
					timeSource: env.timeSource,
				})
				return err
			},
			wantErr:   requireAlreadyExists,
			wantNames: []string{"same"},
		},
		{
			name: "update keeping a name that another endpoint also has",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				env.addDuplicateNamedEndpoints("dup")
				// The name index points at the second endpoint; the first one can still be updated.
				_, err := env.update(t, &persistencespb.NexusEndpointEntry{Id: "id-a", Version: 1}, "dup")
				return err
			},
			wantNames: []string{"dup", "dup"},
		},
		{
			name: "rename of an endpoint that is not indexed under its name keeps that name reserved",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				env.addDuplicateNamedEndpoints("dup")
				if _, err := env.update(t, &persistencespb.NexusEndpointEntry{Id: "id-a", Version: 1}, "solo"); err != nil {
					return err
				}
				_, err := env.client.CreateNexusEndpoint(t.Context(), &internalCreateNexusEndpointRequest{
					spec:       nexusEndpointSpec("dup"),
					clusterID:  1,
					timeSource: env.timeSource,
				})
				return err
			},
			wantErr:   requireAlreadyExists,
			wantNames: []string{"dup", "solo"},
		},
		{
			name: "endpoint not found",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				env.create(t, "existing")
				_, err := env.update(t, &persistencespb.NexusEndpointEntry{Id: "missing"}, "renamed")
				return err
			},
			wantErr:   requireNotFound,
			wantNames: []string{"existing"},
		},
		{
			name: "version mismatch",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				endpoint := env.create(t, "existing")
				_, err := env.update(t, &persistencespb.NexusEndpointEntry{Id: endpoint.Id, Version: endpoint.Version + 1}, "renamed")
				return err
			},
			wantErr:   requireFailedPrecondition,
			wantNames: []string{"existing"},
		},
		{
			name: "persistence error keeps the previous name",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				endpoint := env.create(t, "before")
				env.store.writeErr = errors.New("persistence failure")
				_, err := env.update(t, endpoint, "after")
				return err
			},
			wantErr:   requirePersistenceFailure,
			wantNames: []string{"before"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newNexusEndpointClientTestEnv()
			requireNexusEndpointErr(t, tc.wantErr, tc.run(t, env))
			require.Equal(t, tc.wantNames, env.listedNames(t))
		})
	}
}

func TestNexusEndpointClient_UpdatePreservesCreatedTime(t *testing.T) {
	t.Parallel()

	env := newNexusEndpointClientTestEnv()
	created := env.create(t, "endpoint")
	env.timeSource.Advance(time.Hour)

	resp, err := env.update(t, created, "renamed")
	require.NoError(t, err)
	require.Equal(t, created.Version+1, resp.Entry.Version)
	require.Equal(t, created.Endpoint.CreatedTime.AsTime(), resp.Entry.Endpoint.GetCreatedTime().AsTime())
}

func TestNexusEndpointClient_Delete(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name string
		// run performs the delete under test and returns its error.
		run       func(t *testing.T, env *nexusEndpointClientTestEnv) error
		wantErr   func(*testing.T, error)
		wantNames []string
	}{
		{
			name: "existing endpoint",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				env.create(t, "keep")
				endpoint := env.create(t, "remove")
				_, err := env.client.DeleteNexusEndpoint(t.Context(), &matchingservice.DeleteNexusEndpointRequest{Id: endpoint.Id})
				return err
			},
			wantNames: []string{"keep"},
		},
		{
			name: "renamed endpoint releases its current name only",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				endpoint := env.create(t, "before")
				resp, err := env.update(t, endpoint, "after")
				require.NoError(t, err)
				_, err = env.client.DeleteNexusEndpoint(t.Context(), &matchingservice.DeleteNexusEndpointRequest{Id: resp.Entry.Id})
				if err != nil {
					return err
				}
				_, err = env.client.CreateNexusEndpoint(t.Context(), &internalCreateNexusEndpointRequest{
					spec:       nexusEndpointSpec("after"),
					clusterID:  1,
					timeSource: env.timeSource,
				})
				return err
			},
			wantNames: []string{"after"},
		},
		{
			name: "endpoint not found",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				env.create(t, "keep")
				_, err := env.client.DeleteNexusEndpoint(t.Context(), &matchingservice.DeleteNexusEndpointRequest{Id: "missing"})
				return err
			},
			wantErr:   requireNotFound,
			wantNames: []string{"keep"},
		},
		{
			name: "persistence error keeps the endpoint",
			run: func(t *testing.T, env *nexusEndpointClientTestEnv) error {
				endpoint := env.create(t, "keep")
				env.store.writeErr = errors.New("persistence failure")
				_, err := env.client.DeleteNexusEndpoint(t.Context(), &matchingservice.DeleteNexusEndpointRequest{Id: endpoint.Id})
				return err
			},
			wantErr:   requirePersistenceFailure,
			wantNames: []string{"keep"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newNexusEndpointClientTestEnv()
			requireNexusEndpointErr(t, tc.wantErr, tc.run(t, env))
			require.Equal(t, tc.wantNames, env.listedNames(t))
		})
	}
}

func TestNexusEndpointClient_List(t *testing.T) {
	t.Parallel()

	// Endpoints are listed in ID order, which differs from creation order, so tests read the IDs back from the client.
	setup := func(t *testing.T, count int) (*nexusEndpointClientTestEnv, []string) {
		env := newNexusEndpointClientTestEnv()
		for i := range count {
			env.create(t, fmt.Sprintf("endpoint-%d", i))
		}
		resp, _, err := env.client.ListNexusEndpoints(t.Context(), &matchingservice.ListNexusEndpointsRequest{PageSize: int32(count)})
		require.NoError(t, err)
		ids := make([]string, 0, count)
		for _, entry := range resp.Entries {
			ids = append(ids, entry.Id)
		}
		require.True(t, slices.IsSorted(ids))
		return env, ids
	}

	t.Run("pages through all endpoints", func(t *testing.T) {
		t.Parallel()
		env, ids := setup(t, 5)

		var got []string
		var token []byte
		var pages int
		for {
			resp, _, err := env.client.ListNexusEndpoints(t.Context(), &matchingservice.ListNexusEndpointsRequest{
				NextPageToken: token,
				PageSize:      2,
			})
			require.NoError(t, err)
			require.Equal(t, env.store.tableVersion, resp.TableVersion)
			for _, entry := range resp.Entries {
				got = append(got, entry.Id)
			}
			pages++
			token = resp.NextPageToken
			if len(token) == 0 {
				break
			}
		}
		require.Equal(t, ids, got)
		require.Equal(t, 3, pages)
	})

	t.Run("page token for an unknown endpoint", func(t *testing.T) {
		t.Parallel()
		env, _ := setup(t, 3)

		_, _, err := env.client.ListNexusEndpoints(t.Context(), &matchingservice.ListNexusEndpointsRequest{
			NextPageToken: []byte("missing"),
			PageSize:      2,
		})
		requireFailedPrecondition(t, err)
	})

	t.Run("table version mismatch", func(t *testing.T) {
		t.Parallel()
		env, _ := setup(t, 3)

		_, _, err := env.client.ListNexusEndpoints(t.Context(), &matchingservice.ListNexusEndpointsRequest{
			LastKnownTableVersion: env.store.tableVersion - 1,
			PageSize:              2,
		})
		requireFailedPrecondition(t, err)
	})

	t.Run("newer table version than cached triggers a reload", func(t *testing.T) {
		t.Parallel()
		env, _ := setup(t, 3)
		callsBefore := env.store.listCalls

		_, _, err := env.client.ListNexusEndpoints(t.Context(), &matchingservice.ListNexusEndpointsRequest{
			LastKnownTableVersion: env.store.tableVersion + 5,
			PageSize:              2,
		})
		requireFailedPrecondition(t, err)
		require.Greater(t, env.store.listCalls, callsBefore)
	})

	t.Run("signals table version changes", func(t *testing.T) {
		t.Parallel()
		env, _ := setup(t, 1)

		_, changed, err := env.client.ListNexusEndpoints(t.Context(), &matchingservice.ListNexusEndpointsRequest{PageSize: 10})
		require.NoError(t, err)
		select {
		case <-changed:
			t.Fatal("table version channel closed before any change")
		default:
		}

		env.create(t, "another")
		select {
		case <-changed:
		default:
			t.Fatal("table version channel not closed after a change")
		}
	})
}

func TestNexusEndpointClient_LoadEndpoints(t *testing.T) {
	t.Parallel()

	populate := func(env *nexusEndpointClientTestEnv, count int) {
		for i := range count {
			id := fmt.Sprintf("id-%03d", i)
			env.store.entries[id] = &persistencespb.NexusEndpointEntry{
				Id:       id,
				Version:  1,
				Endpoint: &persistencespb.NexusEndpoint{Spec: nexusEndpointSpec(fmt.Sprintf("endpoint-%03d", i))},
			}
		}
		env.store.tableVersion = int64(count)
	}

	testCases := []struct {
		name          string
		endpointCount int
		listConflicts int
		wantListCalls int
	}{
		{
			name:          "empty table",
			endpointCount: 0,
			wantListCalls: 1,
		},
		{
			name:          "single page",
			endpointCount: 10,
			wantListCalls: 1,
		},
		{
			name:          "multiple pages",
			endpointCount: 2*loadEndpointsPageSize + 1,
			wantListCalls: 3,
		},
		{
			name:          "restarts from the first page after a table version conflict",
			endpointCount: loadEndpointsPageSize + 1,
			listConflicts: 2,
			wantListCalls: 4,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newNexusEndpointClientTestEnv()
			populate(env, tc.endpointCount)
			env.store.listConflicts = tc.listConflicts

			require.NoError(t, env.client.loadEndpoints(t.Context()))

			require.True(t, env.client.hasLoadedEndpoints.Load())
			require.Equal(t, int64(tc.endpointCount), env.client.tableVersion)
			require.Len(t, env.client.endpointEntries, tc.endpointCount)
			require.Len(t, env.client.endpointsByID, tc.endpointCount)
			require.Len(t, env.client.endpointsByName, tc.endpointCount)
			require.Equal(t, tc.wantListCalls, env.store.listCalls)
			ids := make([]string, 0, len(env.client.endpointEntries))
			for _, entry := range env.client.endpointEntries {
				ids = append(ids, entry.Id)
			}
			require.True(t, slices.IsSorted(ids))
		})
	}

	t.Run("persistence error", func(t *testing.T) {
		t.Parallel()
		env := newNexusEndpointClientTestEnv()
		failing := &failingListNexusEndpointStore{fakeNexusEndpointStore: env.store, err: errors.New("persistence failure")}
		client := newEndpointClient(dynamicconfig.GetDurationPropertyFn(time.Minute), failing)

		err := client.loadEndpoints(t.Context())
		require.ErrorContains(t, err, "persistence failure")
		require.False(t, client.hasLoadedEndpoints.Load())
	})

	t.Run("canceled context", func(t *testing.T) {
		t.Parallel()
		env := newNexusEndpointClientTestEnv()
		populate(env, 3)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := env.client.loadEndpoints(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, env.client.hasLoadedEndpoints.Load())
	})

	t.Run("skips loading when already loaded", func(t *testing.T) {
		t.Parallel()
		env := newNexusEndpointClientTestEnv()
		populate(env, 3)
		require.NoError(t, env.client.loadEndpoints(t.Context()))
		callsAfterFirstLoad := env.store.listCalls

		require.NoError(t, env.client.loadEndpoints(t.Context()))
		require.Equal(t, callsAfterFirstLoad, env.store.listCalls)
	})
}

type failingListNexusEndpointStore struct {
	*fakeNexusEndpointStore
	err error
}

func (f *failingListNexusEndpointStore) ListNexusEndpoints(
	context.Context,
	*p.ListNexusEndpointsRequest,
) (*p.ListNexusEndpointsResponse, error) {
	return nil, f.err
}

func requireAlreadyExists(t *testing.T, err error) {
	t.Helper()
	var target *serviceerror.AlreadyExists
	require.ErrorAs(t, err, &target)
}

func requireNotFound(t *testing.T, err error) {
	t.Helper()
	var target *serviceerror.NotFound
	require.ErrorAs(t, err, &target)
}

func requireFailedPrecondition(t *testing.T, err error) {
	t.Helper()
	var target *serviceerror.FailedPrecondition
	require.ErrorAs(t, err, &target)
}

func requirePersistenceFailure(t *testing.T, err error) {
	t.Helper()
	require.ErrorContains(t, err, "persistence failure")
}

// requireNexusEndpointErr runs check on err, or requires that there is no error if check is nil.
func requireNexusEndpointErr(t *testing.T, check func(*testing.T, error), err error) {
	t.Helper()
	if check == nil {
		require.NoError(t, err)
		return
	}
	check(t, err)
}
