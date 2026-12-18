package tests

import (
	"context"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/tests/gen/testspb/v1"
	"go.temporal.io/server/common/namespace"
)

type (
	NewPayloadStoreRequest struct {
		NamespaceID      namespace.ID
		StoreID          string
		IDReusePolicy    chasm.BusinessIDReusePolicy
		IDConflictPolicy chasm.BusinessIDConflictPolicy
		// RequestID, when set, identifies the start request via chasm.WithRequestID.
		RequestID string
	}

	NewPayloadStoreResponse struct {
		RunID string
	}

	DescribePayloadStoreRequest struct {
		NamespaceID namespace.ID
		StoreID     string
	}

	DescribePayloadStoreResponse struct {
		State                *testspb.TestPayloadStore
		ApproximateStateSize int
	}

	ClosePayloadStoreRequest struct {
		NamespaceID namespace.ID
		StoreID     string
	}

	ClosePayloadStoreResponse struct{}

	CancelPayloadStoreRequest struct {
		NamespaceID namespace.ID
		StoreID     string
	}

	CancelPayloadStoreResponse struct{}

	AddPayloadRequest struct {
		NamespaceID namespace.ID
		StoreID     string
		PayloadKey  string
		Payload     *commonpb.Payload
		TTL         time.Duration
		// RequestID, when set, deduplicates the update via chasm.WithRequestID.
		RequestID string
	}

	AddPayloadResponse struct {
		State *testspb.TestPayloadStore
	}

	GetPayloadRequest struct {
		NamespaceID namespace.ID
		StoreID     string
		PayloadKey  string
	}

	GetPayloadResponse struct {
		Payload *commonpb.Payload
	}

	RemovePayloadRequest struct {
		NamespaceID namespace.ID
		StoreID     string
		PayloadKey  string
	}

	RemovePayloadResponse struct {
		State *testspb.TestPayloadStore
	}

	DeletePayloadStoreRequest struct {
		NamespaceID namespace.ID
		StoreID     string
		Reason      string
		Identity    string
	}
)

func NewPayloadStoreHandler(
	ctx context.Context,
	request NewPayloadStoreRequest,
) (NewPayloadStoreResponse, error) {
	result, err := chasm.StartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: request.NamespaceID.String(),
			BusinessID:  request.StoreID,
		},
		func(mutableContext chasm.MutableContext, _ any) (*PayloadStore, error) {
			store, err := NewPayloadStore(mutableContext)
			return store, err
		},
		nil,
		chasm.WithBusinessIDPolicy(request.IDReusePolicy, request.IDConflictPolicy),
		chasm.WithRequestID(request.RequestID),
	)
	if err != nil {
		return NewPayloadStoreResponse{}, err
	}
	return NewPayloadStoreResponse{
		RunID: result.ExecutionKey.RunID,
	}, nil
}

func DescribePayloadStoreHandler(
	ctx context.Context,
	request DescribePayloadStoreRequest,
) (DescribePayloadStoreResponse, error) {
	return chasm.ReadComponent(
		ctx,
		chasm.NewComponentRef[*PayloadStore](
			chasm.ExecutionKey{
				NamespaceID: request.NamespaceID.String(),
				BusinessID:  request.StoreID,
			},
		),
		(*PayloadStore).Describe,
		request,
	)
}

func ClosePayloadStoreHandler(
	ctx context.Context,
	request ClosePayloadStoreRequest,
) (ClosePayloadStoreResponse, error) {
	resp, _, err := chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*PayloadStore](
			chasm.ExecutionKey{
				NamespaceID: request.NamespaceID.String(),
				BusinessID:  request.StoreID,
			},
		),
		(*PayloadStore).Close,
		nil,
	)
	return resp, err
}

func CancelPayloadStoreHandler(
	ctx context.Context,
	request CancelPayloadStoreRequest,
) (CancelPayloadStoreResponse, error) {
	resp, _, err := chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*PayloadStore](
			chasm.ExecutionKey{
				NamespaceID: request.NamespaceID.String(),
				BusinessID:  request.StoreID,
			},
		),
		(*PayloadStore).Cancel,
		request,
	)
	return resp, err
}

func AddPayloadHandler(
	ctx context.Context,
	request AddPayloadRequest,
) (AddPayloadResponse, error) {
	state, _, err := chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*PayloadStore](
			chasm.ExecutionKey{
				NamespaceID: request.NamespaceID.String(),
				BusinessID:  request.StoreID,
			},
		),
		(*PayloadStore).AddPayload,
		request,
		chasm.WithRequestID(request.RequestID),
	)
	if err != nil {
		return AddPayloadResponse{}, err
	}
	return AddPayloadResponse{
		State: state,
	}, nil
}

func GetPayloadHandler(
	ctx context.Context,
	request GetPayloadRequest,
) (GetPayloadResponse, error) {
	payload, err := chasm.ReadComponent(
		ctx,
		chasm.NewComponentRef[*PayloadStore](
			chasm.ExecutionKey{
				NamespaceID: request.NamespaceID.String(),
				BusinessID:  request.StoreID,
			},
		),
		(*PayloadStore).GetPayload,
		request.PayloadKey,
	)
	if err != nil {
		return GetPayloadResponse{}, err
	}
	return GetPayloadResponse{
		Payload: payload,
	}, nil
}

func DeletePayloadStoreHandler(
	ctx context.Context,
	request DeletePayloadStoreRequest,
) error {
	return chasm.DeleteExecution[*PayloadStore](
		ctx,
		chasm.ExecutionKey{
			NamespaceID: request.NamespaceID.String(),
			BusinessID:  request.StoreID,
		},
		chasm.DeleteExecutionRequest{
			TerminateComponentRequest: chasm.TerminateComponentRequest{
				Reason:   request.Reason,
				Identity: request.Identity,
			},
		},
	)
}

func RemovePayloadHandler(
	ctx context.Context,
	request RemovePayloadRequest,
) (RemovePayloadResponse, error) {
	state, _, err := chasm.UpdateComponent(
		ctx,
		chasm.NewComponentRef[*PayloadStore](
			chasm.ExecutionKey{
				NamespaceID: request.NamespaceID.String(),
				BusinessID:  request.StoreID,
			},
		),
		(*PayloadStore).RemovePayload,
		request.PayloadKey,
	)
	if err != nil {
		return RemovePayloadResponse{}, err
	}
	return RemovePayloadResponse{
		State: state,
	}, nil
}

type (
	StartNexusCallerRequest struct {
		NamespaceID namespace.ID
		CallerID    string
	}

	StartNexusCallerResponse struct {
		RunID string
	}

	ScheduleNexusCallerOperationRequest struct {
		NamespaceID namespace.ID
		CallerID    string
		// Key identifies the Operation within the caller.
		Key       string
		Service   string
		Operation string
		// RequestID is the Operation's request ID, sent to the handler with every start attempt.
		RequestID string
		Input     *commonpb.Payload
		// ScheduleToCloseTimeout bounds the Operation, including retries. Zero means no timeout.
		ScheduleToCloseTimeout time.Duration
	}

	RequestCancelNexusCallerOperationRequest struct {
		NamespaceID namespace.ID
		CallerID    string
		Key         string
		RequestID   string
	}

	DescribeNexusCallerRequest struct {
		NamespaceID namespace.ID
		CallerID    string
	}
)

func nexusCallerRef(namespaceID namespace.ID, callerID string) chasm.ComponentRef {
	return chasm.NewComponentRef[*NexusCaller](chasm.ExecutionKey{
		NamespaceID: namespaceID.String(),
		BusinessID:  callerID,
	})
}

// StartNexusCallerHandler starts a NexusCaller execution.
func StartNexusCallerHandler(
	ctx context.Context,
	request StartNexusCallerRequest,
) (StartNexusCallerResponse, error) {
	result, err := chasm.StartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: request.NamespaceID.String(),
			BusinessID:  request.CallerID,
		},
		func(chasm.MutableContext, any) (*NexusCaller, error) {
			return newNexusCaller(), nil
		},
		nil,
	)
	if err != nil {
		return StartNexusCallerResponse{}, err
	}
	return StartNexusCallerResponse{RunID: result.ExecutionKey.RunID}, nil
}

// ScheduleNexusCallerOperationHandler schedules a __temporal_system Nexus Operation owned by the caller.
func ScheduleNexusCallerOperationHandler(
	ctx context.Context,
	request ScheduleNexusCallerOperationRequest,
) (*testspb.TestNexusCaller, error) {
	state, _, err := chasm.UpdateComponent(
		ctx,
		nexusCallerRef(request.NamespaceID, request.CallerID),
		(*NexusCaller).ScheduleOperation,
		request,
	)
	return state, err
}

// RequestCancelNexusCallerOperationHandler requests Nexus cancellation of one of the caller's Operations.
func RequestCancelNexusCallerOperationHandler(
	ctx context.Context,
	request RequestCancelNexusCallerOperationRequest,
) (*testspb.TestNexusCaller, error) {
	state, _, err := chasm.UpdateComponent(
		ctx,
		nexusCallerRef(request.NamespaceID, request.CallerID),
		(*NexusCaller).RequestCancelOperation,
		request,
	)
	return state, err
}

// DescribeNexusCallerHandler returns what the caller recorded about each of its Operations.
func DescribeNexusCallerHandler(
	ctx context.Context,
	request DescribeNexusCallerRequest,
) (*testspb.TestNexusCaller, error) {
	return chasm.ReadComponent(
		ctx,
		nexusCallerRef(request.NamespaceID, request.CallerID),
		(*NexusCaller).Describe,
		request,
	)
}
