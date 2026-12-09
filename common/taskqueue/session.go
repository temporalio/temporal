package taskqueue

import (
	sessionpb "go.temporal.io/api/session/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// SessionWorkerStickyQueue is the name of the sticky queue of a worker servicing sessions: a multi-session worker's
// sticky queue is named after its instance key, and a single-session worker's after its stable identity. It is "" for
// a worker without session options.
func SessionWorkerStickyQueue(options *sessionpb.WorkerSessionOptions, workerInstanceKey string) string {
	switch options.GetAdmission().(type) {
	case *sessionpb.WorkerSessionOptions_MultiSession:
		return workerInstanceKey
	case *sessionpb.WorkerSessionOptions_SingleSession:
		return options.GetSingleSession().GetStableIdentity()
	default:
		return ""
	}
}

// SetLoadedSingleSessionQueues sets the namespace estimate on a newly built
// DescribeTaskQueueResponse or DescribeWorkerDeploymentVersionResponse.
// TODO: Set the typed field directly once the public API dependency includes it.
func SetLoadedSingleSessionQueues(response proto.Message, count int64) {
	const fieldNumber = 10
	message := response.ProtoReflect()
	if field := message.Descriptor().Fields().ByName("loaded_single_session_queues"); field != nil {
		message.Set(field, protoreflect.ValueOfInt64(count))
	} else if count != 0 {
		unknown := protowire.AppendTag(message.GetUnknown(), fieldNumber, protowire.VarintType)
		message.SetUnknown(protowire.AppendVarint(unknown, uint64(count)))
	}
}
