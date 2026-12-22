package concurrency

import (
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/testing/protorequire"
)

func TestStripRestoreComponentRefNamespace(t *testing.T) {
	_, err := StripComponentRefNamespace(nil)
	require.Error(t, err)
	_, err = StripComponentRefNamespace([]byte("not a ref"))
	require.Error(t, err)

	ref := &persistencespb.ChasmComponentRef{
		NamespaceId:   "ns",
		BusinessId:    "activity-id",
		RunId:         "activity-run",
		ArchetypeId:   5,
		ComponentPath: []string{"activities", "a"},
		ExecutionVersionedTransition: &persistencespb.VersionedTransition{
			NamespaceFailoverVersion: 1,
			TransitionCount:          3,
		},
	}
	data, err := ref.Marshal()
	require.NoError(t, err)

	stripped, err := StripComponentRefNamespace(data)
	require.NoError(t, err)
	require.Less(t, len(stripped), len(data))
	strippedRef := &persistencespb.ChasmComponentRef{}
	require.NoError(t, strippedRef.Unmarshal(stripped))
	require.Empty(t, strippedRef.GetNamespaceId())

	restored, err := RestoreComponentRefNamespace(stripped, "ns")
	require.NoError(t, err)
	restoredRef := &persistencespb.ChasmComponentRef{}
	require.NoError(t, restoredRef.Unmarshal(restored))
	protorequire.ProtoEqual(t, ref, restoredRef)
}
