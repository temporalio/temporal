package faultinjection

import (
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/testx/failpoint"
)

type dataStoreFactory struct {
	baseFactory persistence.DataStoreFactory
	registry    *failpoint.Registry

	taskStore          persistence.TaskStore
	fairTaskStore      persistence.TaskStore
	shardStore         persistence.ShardStore
	metadataStore      persistence.MetadataStore
	executionStore     persistence.ExecutionStore
	queue              persistence.Queue
	queueV2            persistence.QueueV2
	clusterMDStore     persistence.ClusterMetadataStore
	nexusEndpointStore persistence.NexusEndpointStore
}

// NewDataStoreFactory wraps the base stores with before and after failpoints.
func NewDataStoreFactory(baseFactory persistence.DataStoreFactory, registry *failpoint.Registry) persistence.DataStoreFactory {
	return &dataStoreFactory{
		baseFactory: baseFactory,
		registry:    registry,
	}
}

func (d *dataStoreFactory) Close() {
	d.baseFactory.Close()
}

func (d *dataStoreFactory) NewTaskStore() (persistence.TaskStore, error) {
	if d.taskStore == nil {
		baseStore, err := d.baseFactory.NewTaskStore()
		if err != nil {
			return nil, err
		}
		d.taskStore = newFaultInjectionTaskStore(
			baseStore,
			storeFailpoints{registry: d.registry, store: config.TaskStoreName},
		)
	}
	return d.taskStore, nil
}

func (d *dataStoreFactory) NewFairTaskStore() (persistence.TaskStore, error) {
	if d.fairTaskStore == nil {
		baseStore, err := d.baseFactory.NewFairTaskStore()
		if err != nil {
			return nil, err
		}
		d.fairTaskStore = newFaultInjectionTaskStore(
			baseStore,
			storeFailpoints{registry: d.registry, store: config.TaskStoreName},
		)
	}
	return d.fairTaskStore, nil
}

func (d *dataStoreFactory) NewShardStore() (persistence.ShardStore, error) {
	if d.shardStore == nil {
		baseStore, err := d.baseFactory.NewShardStore()
		if err != nil {
			return nil, err
		}
		d.shardStore = newFaultInjectionShardStore(
			baseStore,
			storeFailpoints{registry: d.registry, store: config.ShardStoreName},
		)
	}
	return d.shardStore, nil
}

func (d *dataStoreFactory) NewMetadataStore() (persistence.MetadataStore, error) {
	if d.metadataStore == nil {
		baseStore, err := d.baseFactory.NewMetadataStore()
		if err != nil {
			return nil, err
		}
		d.metadataStore = newFaultInjectionMetadataStore(
			baseStore,
			storeFailpoints{registry: d.registry, store: config.MetadataStoreName},
		)
	}
	return d.metadataStore, nil
}

func (d *dataStoreFactory) NewExecutionStore() (persistence.ExecutionStore, error) {
	if d.executionStore == nil {
		baseStore, err := d.baseFactory.NewExecutionStore()
		if err != nil {
			return nil, err
		}
		d.executionStore = newFaultInjectionExecutionStore(
			baseStore,
			storeFailpoints{registry: d.registry, store: config.ExecutionStoreName},
		)
	}
	return d.executionStore, nil
}

func (d *dataStoreFactory) NewQueue(queueType persistence.QueueType) (persistence.Queue, error) {
	if d.queue == nil {
		baseQueue, err := d.baseFactory.NewQueue(queueType)
		if err != nil {
			return baseQueue, err
		}
		d.queue = newFaultInjectionQueue(
			baseQueue,
			storeFailpoints{registry: d.registry, store: config.QueueName},
		)
	}
	return d.queue, nil
}

func (d *dataStoreFactory) NewQueueV2() (persistence.QueueV2, error) {
	if d.queueV2 == nil {
		baseQueue, err := d.baseFactory.NewQueueV2()
		if err != nil {
			return baseQueue, err
		}
		d.queueV2 = newFaultInjectionQueueV2(
			baseQueue,
			storeFailpoints{registry: d.registry, store: config.QueueV2Name},
		)
	}
	return d.queueV2, nil
}

func (d *dataStoreFactory) NewClusterMetadataStore() (persistence.ClusterMetadataStore, error) {
	if d.clusterMDStore == nil {
		baseStore, err := d.baseFactory.NewClusterMetadataStore()
		if err != nil {
			return nil, err
		}
		d.clusterMDStore = newFaultInjectionClusterMetadataStore(
			baseStore,
			storeFailpoints{registry: d.registry, store: config.ClusterMDStoreName},
		)
	}
	return d.clusterMDStore, nil
}

func (d *dataStoreFactory) NewNexusEndpointStore() (persistence.NexusEndpointStore, error) {
	if d.nexusEndpointStore == nil {
		baseStore, err := d.baseFactory.NewNexusEndpointStore()
		if err != nil {
			return nil, err
		}
		d.nexusEndpointStore = newFaultInjectionNexusEndpointStore(
			baseStore,
			storeFailpoints{registry: d.registry, store: config.NexusEndpointStoreName},
		)
	}
	return d.nexusEndpointStore, nil
}
