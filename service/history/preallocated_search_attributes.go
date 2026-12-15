package history

import (
	"context"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.uber.org/fx"
)

const registerPreallocatedSearchAttributesAttemptTimeout = 30 * time.Second

var registerPreallocatedSearchAttributesRetryPolicy = backoff.NewExponentialRetryPolicy(time.Second).
	WithMaximumInterval(time.Minute).
	WithExpirationInterval(10 * time.Minute)

// RegisterPreallocatedSearchAttributeMappings adds the custom search attribute fields listed in
// cluster metadata to the mappings of the Elasticsearch visibility indexes. The index mapping is
// not dynamic, so values of unmapped fields are not indexed, and queries on them return nothing.
// Cluster metadata is keyed by index name only. So it can list fields that the index does not
// have, for example when a new Elasticsearch cluster reuses the index name.
// The pre-allocated fields (eg: Keyword01) and the other custom fields are added in separate
// requests, so a failure on one of the other fields does not block the pre-allocated fields.
// It runs in the background when the service starts, and retries failures for a limited time.
func RegisterPreallocatedSearchAttributeMappings(
	lc fx.Lifecycle,
	visibilityManager manager.VisibilityManager,
	searchAttributesProvider searchattribute.Provider,
	logger log.Logger,
) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			wg.Go(func() {
				registerPreallocatedSearchAttributeMappings(
					ctx,
					visibilityManager,
					searchAttributesProvider,
					registerPreallocatedSearchAttributesRetryPolicy,
					logger,
				)
			})
			return nil
		},
		OnStop: func(context.Context) error {
			cancel()
			wg.Wait()
			return nil
		},
	})
}

func registerPreallocatedSearchAttributeMappings(
	ctx context.Context,
	visibilityManager manager.VisibilityManager,
	searchAttributesProvider searchattribute.Provider,
	retryPolicy backoff.RetryPolicy,
	logger log.Logger,
) {
	visibilityManagers := []manager.VisibilityManager{visibilityManager}
	if visibilityManagerDual, ok := visibilityManager.(*visibility.VisibilityManagerDual); ok {
		visibilityManagers = []manager.VisibilityManager{
			visibilityManagerDual.GetPrimaryVisibility(),
			visibilityManagerDual.GetSecondaryVisibility(),
		}
	}

	for _, visManager := range visibilityManagers {
		// TODO: Other visibility stores don't support adding search attributes.
		if visManager.GetStoreNames()[0] != esconfig.PersistenceName {
			continue
		}
		indexName := visManager.GetIndexName()
		for _, preallocated := range []bool{true, false} {
			fieldKind := "pre-allocated"
			if !preallocated {
				fieldKind = "other"
			}
			err := backoff.ThrottleRetryContext(
				ctx,
				func(ctx context.Context) error {
					return registerCustomFieldMappings(ctx, visManager, searchAttributesProvider, preallocated)
				},
				retryPolicy,
				nil,
			)
			if err != nil {
				logger.Error("Failed to register custom search attribute mappings.",
					tag.ESIndex(indexName), tag.NewStringTag("field-kind", fieldKind), tag.Error(err))
				continue
			}
			logger.Info("Registered custom search attribute mappings.",
				tag.ESIndex(indexName), tag.NewStringTag("field-kind", fieldKind))
		}
	}
}

// registerCustomFieldMappings adds the mappings of the custom fields in cluster metadata in one
// request: the pre-allocated fields if preallocated is true, and the other custom fields if it
// is false. Adding a field that is already mapped with the same type doesn't change it.
func registerCustomFieldMappings(
	ctx context.Context,
	visManager manager.VisibilityManager,
	searchAttributesProvider searchattribute.Provider,
	preallocated bool,
) error {
	searchAttributes, err := searchAttributesProvider.GetSearchAttributes(visManager.GetIndexName(), false)
	if err != nil {
		return err
	}
	fields := make(map[string]enumspb.IndexedValueType)
	for name, valueType := range searchAttributes.Custom() {
		if sadefs.IsPreallocatedCSAFieldName(name, valueType) == preallocated {
			fields[name] = valueType
		}
	}
	if len(fields) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, registerPreallocatedSearchAttributesAttemptTimeout)
	defer cancel()
	return visManager.AddSearchAttributes(ctx, &manager.AddSearchAttributesRequest{SearchAttributes: fields})
}
