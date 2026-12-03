module go.temporal.io/server/tests/mixedbrain

go 1.27.4

require (
	github.com/blang/semver/v4 v4.0.0
	github.com/siderolabs/grpc-proxy v0.5.2
	github.com/stretchr/testify v1.12.1
	github.com/temporalio/omes v0.0.0-20260915193711-9667582a3051
	go.temporal.io/api v1.64.5-0.20261202033814-ea8b6f743b4e
	go.temporal.io/server v0.0.0-00010101000000-000000000000
	google.golang.org/grpc v1.83.2
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/gofrs/flock v0.13.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.30.0 // indirect
	github.com/hashicorp/errwrap v1.1.0 // indirect
	github.com/hashicorp/go-multierror v1.1.1 // indirect
	github.com/nexus-rpc/nexus-proto-annotations v0.1.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.27.1 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20260928230214-8a89bd6388cc // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260928230214-8a89bd6388cc // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace go.temporal.io/server => ../..

replace go.temporal.io/sdk => go.temporal.io/sdk v1.42.0
