package tasktoken

import (
	"errors"

	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
)

type Serializer struct{}

// MaxForceRescheduleActivityTokens is the maximum batch size for HistoryService.ForceRescheduleActivities.
const MaxForceRescheduleActivityTokens = 100

// NewSerializer creates a new instance of Serializer
func NewSerializer() *Serializer {
	return &Serializer{}
}

func (s *Serializer) Serialize(taskToken *tokenspb.Task) ([]byte, error) {
	if taskToken == nil {
		return nil, nil
	}
	return taskToken.Marshal()
}

func (s *Serializer) Deserialize(data []byte) (*tokenspb.Task, error) {
	taskToken := &tokenspb.Task{}
	err := taskToken.Unmarshal(data)
	return taskToken, err
}

// DeserializeForceRescheduleActivityTokens validates the entire batch before it is applied.
func (s *Serializer) DeserializeForceRescheduleActivityTokens(namespaceID string, taskTokens [][]byte) ([]*tokenspb.Task, error) {
	if namespaceID == "" {
		return nil, serviceerror.NewInvalidArgument("Namespace ID is required")
	}
	if len(taskTokens) > MaxForceRescheduleActivityTokens {
		return nil, serviceerror.NewInvalidArgumentf("At most %d activity task tokens are allowed", MaxForceRescheduleActivityTokens)
	}

	tokens := make([]*tokenspb.Task, 0, len(taskTokens))
	for i, taskToken := range taskTokens {
		token, err := s.DeserializeForceRescheduleActivityToken(namespaceID, taskToken)
		if err != nil {
			return nil, serviceerror.NewInvalidArgumentf("Activity task token at index %d: %v", i, err)
		}
		tokens = append(tokens, token)
	}
	return tokens, nil
}

// DeserializeForceRescheduleActivityToken returns the workflow activity task token in data. It fails if data is
// malformed, belongs to another namespace, or is not a workflow activity task token.
func (s *Serializer) DeserializeForceRescheduleActivityToken(namespaceID string, data []byte) (*tokenspb.Task, error) {
	token, err := s.Deserialize(data)
	if err != nil {
		return nil, errors.New("cannot deserialize")
	}
	if token.GetNamespaceId() != namespaceID {
		return nil, errors.New("does not match the request namespace")
	}
	if token.GetWorkflowId() == "" || token.GetRunId() == "" || token.GetScheduledEventId() <= 0 ||
		token.GetActivityId() == "" || token.GetAttempt() <= 0 || len(token.GetComponentRef()) > 0 {
		return nil, errors.New("not a workflow activity task token")
	}
	return token, nil
}

func (s *Serializer) SerializeQueryTaskToken(taskToken *tokenspb.QueryTask) ([]byte, error) {
	if taskToken == nil {
		return nil, nil
	}
	return taskToken.Marshal()
}

func (s *Serializer) DeserializeQueryTaskToken(data []byte) (*tokenspb.QueryTask, error) {
	taskToken := tokenspb.QueryTask{}
	err := taskToken.Unmarshal(data)
	return &taskToken, err
}

func (s *Serializer) SerializeNexusTaskToken(taskToken *tokenspb.NexusTask) ([]byte, error) {
	if taskToken == nil {
		return nil, nil
	}
	return taskToken.Marshal()
}

func (s *Serializer) DeserializeNexusTaskToken(data []byte) (*tokenspb.NexusTask, error) {
	taskToken := tokenspb.NexusTask{}
	err := taskToken.Unmarshal(data)
	return &taskToken, err
}

func (s *Serializer) DeserializeChasmComponentRef(data []byte) (*persistencespb.ChasmComponentRef, error) {
	token := persistencespb.ChasmComponentRef{}
	err := token.Unmarshal(data)
	return &token, err
}
