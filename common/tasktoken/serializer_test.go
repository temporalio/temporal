package tasktoken

import (
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
)

func TestDeserializeForceRescheduleActivityToken(t *testing.T) {
	t.Parallel()

	const namespaceID = "namespace-id"
	workflowToken := NewActivityTaskToken(namespaceID, "workflow-id", "run-id", 5, "activity-id", "activity-type", 1, nil, 0, 0, nil, 0)
	newRef := func(namespaceID, businessID string) []byte {
		data, err := (&persistencespb.ChasmComponentRef{NamespaceId: namespaceID, BusinessId: businessID}).Marshal()
		require.NoError(t, err)
		return data
	}
	standaloneToken := NewActivityTaskToken(namespaceID, "", "", 0, "", "activity-type", 1, nil, 0, 0, newRef(namespaceID, "activity-id"), 3)

	for _, tc := range []struct {
		name       string
		token      *tokenspb.Task
		data       []byte
		businessID string
		err        string
	}{
		{name: "workflow activity", token: workflowToken, businessID: "workflow-id"},
		{name: "standalone activity", token: standaloneToken, businessID: "activity-id"},
		{name: "malformed", data: []byte{0xff}, err: "cannot deserialize"},
		{
			name:  "another namespace",
			token: NewActivityTaskToken("other", "workflow-id", "run-id", 5, "activity-id", "activity-type", 1, nil, 0, 0, nil, 0),
			err:   "does not match the request namespace",
		},
		{
			name:  "no attempt",
			token: NewActivityTaskToken(namespaceID, "workflow-id", "run-id", 5, "activity-id", "activity-type", 0, nil, 0, 0, nil, 0),
			err:   "not an activity task token",
		},
		{
			name:  "no scheduled event",
			token: NewActivityTaskToken(namespaceID, "workflow-id", "run-id", 0, "activity-id", "activity-type", 1, nil, 0, 0, nil, 0),
			err:   "not an activity task token",
		},
		{
			name:  "malformed component reference",
			token: NewActivityTaskToken(namespaceID, "", "", 0, "", "activity-type", 1, nil, 0, 0, []byte{0xff}, 0),
			err:   "has an invalid component reference",
		},
		{
			name:  "component reference in another namespace",
			token: NewActivityTaskToken(namespaceID, "", "", 0, "", "activity-type", 1, nil, 0, 0, newRef("other", "activity-id"), 0),
			err:   "does not match the request namespace",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := NewSerializer()
			data := tc.data
			if tc.token != nil {
				var err error
				data, err = s.Serialize(tc.token)
				require.NoError(t, err)
			}
			token, err := s.DeserializeForceRescheduleActivityToken(namespaceID, data)
			if tc.err != "" {
				require.EqualError(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.businessID, BusinessID(token))
		})
	}
}
