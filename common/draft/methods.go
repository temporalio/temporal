package draft

import (
	"errors"
	"strings"
	"unicode"

	_ "go.temporal.io/api/operatorservice/v1"
	protometapb "go.temporal.io/api/protometa/v1"
	_ "go.temporal.io/api/workflowservice/v1"
	_ "go.temporal.io/server/common/draft/requiretag"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// coveredMethodServices lists the public frontend gRPC services whose unary
// RPCs pass through DraftFieldsInterceptor.MethodIntercept (covering both gRPC
// and HTTPAPIServer on frontend and internal-frontend). Admin/internode
// services, streaming RPCs, and custom HTTP routes are excluded from runtime
// draft_method gating.
var coveredMethodServices = map[protoreflect.FullName]bool{
	"temporal.api.workflowservice.v1.WorkflowService": true,
	"temporal.api.operatorservice.v1.OperatorService": true,
}

// Methods scans protoregistry.GlobalFiles for temporal.api.* unary RPCs
// annotated with draft_method on covered frontend services and returns a map
// from gRPC full method name ("/<pkg>.<Service>/<Method>") to feature name.
func Methods() map[string]string {
	return MethodsFromFiles(protoregistry.GlobalFiles)
}

// MethodsFromFiles scans files for temporal.api.* unary RPCs annotated with
// draft_method on covered frontend services and returns a map from gRPC full
// method name ("/<pkg>.<Service>/<Method>") to feature name.
func MethodsFromFiles(files *protoregistry.Files) map[string]string {
	methods := map[string]string{}
	if files == nil {
		return methods
	}
	files.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		if !strings.HasPrefix(string(file.Package()), "temporal.api.") {
			return true
		}
		services := file.Services()
		for i := 0; i < services.Len(); i++ {
			service := services.Get(i)
			if !coveredMethodServices[service.FullName()] {
				continue
			}
			serviceMethods := service.Methods()
			for j := 0; j < serviceMethods.Len(); j++ {
				method := serviceMethods.Get(j)
				if method.IsStreamingClient() || method.IsStreamingServer() {
					continue
				}
				if !proto.HasExtension(method.Options(), protometapb.E_DraftMethod) {
					continue
				}
				feature, _ := proto.GetExtension(method.Options(), protometapb.E_DraftMethod).(string)
				fullMethod := "/" + string(service.FullName()) + "/" + string(method.Name())
				methods[fullMethod] = feature
			}
		}
		return true
	})
	return methods
}

// IsEnabled checks whether feature is enabled in s, recovering from any panic
// in s's dynamic-config loader so runtime draft_method checks fail closed.
// Empty or whitespace-containing feature tokens always fail closed without
// invoking s.
func IsEnabled(s *Selection, feature string) (enabled bool, err error) {
	if s == nil || feature == "" || strings.ContainsFunc(feature, unicode.IsSpace) {
		return false, nil
	}
	defer func() {
		if recover() != nil {
			enabled = false
			err = errors.New("draft feature check failed")
		}
	}()
	return s.Enabled(feature), nil
}
