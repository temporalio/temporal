package concurrency

import (
	"errors"

	persistencespb "go.temporal.io/server/api/persistence/v1"
)

var errEmptyComponentRef = errors.New("empty component ref")

// StripComponentRefNamespace returns serialized CHASM component ref bytes with the namespace ID
// removed, for a slot owner: the namespace is the limiter's, so there's no need to store it in
// every slot. The result is not a valid ref until [RestoreComponentRefNamespace] puts a namespace
// ID back.
func StripComponentRefNamespace(data []byte) ([]byte, error) {
	return setComponentRefNamespace(data, "")
}

// RestoreComponentRefNamespace returns serialized component ref bytes produced by
// [StripComponentRefNamespace] with namespaceID put back, so they can be used as a ref again.
func RestoreComponentRefNamespace(data []byte, namespaceID string) ([]byte, error) {
	return setComponentRefNamespace(data, namespaceID)
}

func setComponentRefNamespace(data []byte, namespaceID string) ([]byte, error) {
	if len(data) == 0 {
		return nil, errEmptyComponentRef
	}
	var ref persistencespb.ChasmComponentRef
	if err := ref.Unmarshal(data); err != nil {
		return nil, err
	}
	ref.NamespaceId = namespaceID
	return ref.Marshal()
}
