package dynamicconfig_test

import (
	"errors"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
)

const (
	// dynamic config for tests
	unknownKey                                        = "unknownKey"
	testGetPropertyKey                                = "testGetPropertyKey"
	testCaseInsensitivePropertyKey                    = "testCaseInsensitivePropertyKey"
	testGetIntPropertyKey                             = "testGetIntPropertyKey"
	testGetFloat64PropertyKey                         = "testGetFloat64PropertyKey"
	testGetDurationPropertyKey                        = "testGetDurationPropertyKey"
	testGetBoolPropertyKey                            = "testGetBoolPropertyKey"
	testGetStringPropertyKey                          = "testGetStringPropertyKey"
	testGetMapPropertyKey                             = "testGetMapPropertyKey"
	testGetTypedPropertyKey                           = "testGetTypedPropertyKey"
	testGetIntPropertyFilteredByNamespaceKey          = "testGetIntPropertyFilteredByNamespaceKey"
	testGetDurationPropertyFilteredByNamespaceKey     = "testGetDurationPropertyFilteredByNamespaceKey"
	testGetIntPropertyFilteredByTaskQueueInfoKey      = "testGetIntPropertyFilteredByTaskQueueInfoKey"
	testGetDurationPropertyFilteredByTaskQueueInfoKey = "testGetDurationPropertyFilteredByTaskQueueInfoKey"
	testGetDurationPropertyFilteredByTaskTypeKey      = "testGetDurationPropertyFilteredByTaskTypeKey"
	testGetDurationPropertyStructuredDefaults         = "testGetDurationPropertyStructuredDefaults"
	testGetBoolPropertyFilteredByNamespaceIDKey       = "testGetBoolPropertyFilteredByNamespaceIDKey"
	testGetBoolPropertyFilteredByTaskQueueInfoKey     = "testGetBoolPropertyFilteredByTaskQueueInfoKey"
	testGetStringPropertyFilteredByNamespaceKey       = "testGetStringPropertyFilteredByNamespaceKey"
	testGetStringPropertyFilteredByNamespaceIDKey     = "testGetStringPropertyFilteredByNamespaceIDKey"
	testGetIntPropertyFilteredByDestinationKey        = "testGetIntPropertyFilteredByDestinationKey"
	testGetDurationPropertyFilteredByChasmTaskTypeKey = "testGetDurationPropertyFilteredByChasmTaskTypeKey"
)

// Note: fileBasedClientSuite also heavily tests Collection, since some tests are easier with data
// provided from a file.
type collectionSuite struct {
	suite.Suite
	client *testSubscribableClient
	cln    *dynamicconfig.Collection
}

func TestCollectionSuite(t *testing.T) {
	s := new(collectionSuite)
	suite.Run(t, s)
}

func (s *collectionSuite) SetupTest() {
	dynamicconfig.ResetRegistryForTest()
	s.client = newTestSubscribableClient()
	logger := log.NewNoopLogger()
	s.cln = dynamicconfig.NewCollection(s.client, logger)
	s.cln.Start()
}

func (s *collectionSuite) TearDownTest() {
	s.cln.Stop()
}

func (s *collectionSuite) TestGetIntProperty() {
	setting := dynamicconfig.NewGlobalIntSetting(testGetIntPropertyKey, 10, "")
	value := setting.Get(s.cln)
	s.Equal(10, value())
	s.client.SetValue(testGetIntPropertyKey, 50)
	s.Equal(50, value())
	s.client.SetValue(testGetIntPropertyKey, uint32(50000))
	s.Equal(50000, value())
}

func (s *collectionSuite) TestGetIntPropertyFilteredByNamespace() {
	setting := dynamicconfig.NewNamespaceIntSetting(testGetIntPropertyFilteredByNamespaceKey, 10, "")
	namespace := "testNamespace"
	value := setting.Get(s.cln)
	s.Equal(10, value(namespace))
	s.client.SetValue(testGetIntPropertyFilteredByNamespaceKey, 50)
	s.Equal(50, value(namespace))
}

func (s *collectionSuite) TestDumpConfiguredValues() {
	key := dynamicconfig.MakeKey("unregistered-dump-key")
	configured := []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: "team-a"}, Value: 42},
		{Value: 10},
	}
	testCases := []struct {
		name    string
		client  dynamicconfig.Client
		want    dynamicconfig.ConfigValueMap
		wantErr string
	}{
		{
			name:   "empty client",
			client: dynamicconfig.NewNoopClient(),
			want:   dynamicconfig.ConfigValueMap{},
		},
		{
			name:   "configured unregistered key",
			client: dynamicconfig.StaticClient{key: configured},
			want:   dynamicconfig.ConfigValueMap{key: configured},
		},
		{
			name:    "unsupported client",
			client:  s.client,
			wantErr: "dynamic config client does not support dumping configured values",
		},
	}
	for _, testCase := range testCases {
		s.Run(testCase.name, func() {
			t := s.T()
			collection := dynamicconfig.NewCollection(testCase.client, log.NewNoopLogger())
			got, err := collection.DumpConfiguredValues()
			if testCase.wantErr != "" {
				require.EqualError(t, err, testCase.wantErr)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, testCase.want, got)
		})
	}
}

type configValueClientFunc func(dynamicconfig.Key) []dynamicconfig.ConstrainedValue

func (f configValueClientFunc) GetValue(key dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	return f(key)
}

func (s *collectionSuite) TestGetEffectiveValue() {
	normalSetting := dynamicconfig.NewNamespaceIntSetting("effective-resolution", 10, "")
	constrainedDefaultSetting := dynamicconfig.NewNamespaceIntSettingWithConstrainedDefault(
		"effective-constrained-default",
		[]dynamicconfig.TypedConstrainedValue[int]{
			{Constraints: dynamicconfig.Constraints{Namespace: "special"}, Value: 34},
			{Value: 10},
		},
		"",
	)
	registeredDefaultSetting := dynamicconfig.NewGlobalIntSetting("effective-registered-default", 10, "")
	singleReadSetting := dynamicconfig.NewGlobalIntSetting("effective-single-read", 0, "")
	conversions := 0
	conversionSetting := dynamicconfig.NewGlobalTypedSettingWithConverter(
		"effective-isolated-conversion-cache",
		func(value any) (int, error) {
			conversions++
			return value.(int), nil
		},
		0,
		"",
	)

	s.Run("all precedences and value types", func() {
		testCases := []struct {
			name             string
			setting          dynamicconfig.GenericSetting
			constraints      dynamicconfig.Constraints
			queryConstraints dynamicconfig.Constraints
			configuredValue  any
		}{
			{
				name:            "global bool",
				setting:         dynamicconfig.NewGlobalBoolSetting("effective-global", false, ""),
				configuredValue: true,
			},
			{
				name:        "namespace int with unused constraint",
				setting:     dynamicconfig.NewNamespaceIntSetting("effective-namespace", 1, ""),
				constraints: dynamicconfig.Constraints{Namespace: "namespace"},
				queryConstraints: dynamicconfig.Constraints{
					Namespace: "namespace", TaskQueueName: "unused-task-queue",
				},
				configuredValue: 2,
			},
			{
				name:            "namespace ID float",
				setting:         dynamicconfig.NewNamespaceIDFloatSetting("effective-namespace-id", 1, ""),
				constraints:     dynamicconfig.Constraints{NamespaceID: "namespace-id"},
				configuredValue: 2.5,
			},
			{
				name:    "task queue string",
				setting: dynamicconfig.NewTaskQueueStringSetting("effective-task-queue", "default", ""),
				constraints: dynamicconfig.Constraints{
					Namespace: "namespace", TaskQueueName: "task-queue", TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				},
				configuredValue: "configured",
			},
			{
				name:            "shard ID duration",
				setting:         dynamicconfig.NewShardIDDurationSetting("effective-shard-id", time.Second, ""),
				constraints:     dynamicconfig.Constraints{ShardID: 123},
				configuredValue: 2 * time.Second,
			},
			{
				name:            "task type map",
				setting:         dynamicconfig.NewTaskTypeMapSetting("effective-task-type", nil, ""),
				constraints:     dynamicconfig.Constraints{TaskType: enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK},
				configuredValue: map[string]any{"value": "configured"},
			},
			{
				name:    "destination typed",
				setting: dynamicconfig.NewDestinationTypedSetting("effective-destination", []string{"default"}, ""),
				constraints: dynamicconfig.Constraints{
					Namespace: "namespace", Destination: "destination",
				},
				configuredValue: []string{"configured"},
			},
			{
				name:            "CHASM task type",
				setting:         dynamicconfig.NewChasmTaskTypeIntSetting("effective-chasm-task-type", 1, ""),
				constraints:     dynamicconfig.Constraints{ChasmTaskType: "task-type"},
				configuredValue: 2,
			},
		}

		for _, testCase := range testCases {
			s.Run(testCase.name, func() {
				s.client.Set(testCase.setting.Key().String(), []dynamicconfig.ConstrainedValue{
					{Constraints: testCase.constraints, Value: testCase.configuredValue},
				})
				queryConstraints := testCase.queryConstraints
				if queryConstraints == (dynamicconfig.Constraints{}) {
					queryConstraints = testCase.constraints
				}
				value, _, err := s.cln.GetEffectiveValue(testCase.setting.Key(), queryConstraints)
				s.Require().NoError(err)
				s.Require().Equal(testCase.configuredValue, value)
			})
		}
	})

	s.Run("normal setting resolution", func() {
		s.client.Set(normalSetting.Key().String(), []dynamicconfig.ConstrainedValue{
			{Constraints: dynamicconfig.Constraints{Namespace: "configured"}, Value: 50},
			{Value: 20},
		})

		for _, testCase := range []struct {
			namespace string
			expected  int
		}{
			{namespace: "configured", expected: 50},
			{namespace: "other", expected: 20},
		} {
			value, _, err := s.cln.GetEffectiveValue(normalSetting.Key(), dynamicconfig.Constraints{Namespace: testCase.namespace})
			s.Require().NoError(err)
			s.Require().Equal(testCase.expected, value)
		}

		s.client.Set(normalSetting.Key().String(), nil)
		value, _, err := s.cln.GetEffectiveValue(normalSetting.Key(), dynamicconfig.Constraints{Namespace: "configured"})
		s.Require().NoError(err)
		s.Require().Equal(10, value)
	})

	s.Run("constrained default resolution", func() {
		s.client.Set(constrainedDefaultSetting.Key().String(), []dynamicconfig.ConstrainedValue{
			{Constraints: dynamicconfig.Constraints{Namespace: "configured"}, Value: 50},
			{Value: 20},
		})

		for _, testCase := range []struct {
			namespace string
			expected  int
		}{
			{namespace: "configured", expected: 50},
			{namespace: "special", expected: 34},
			{namespace: "other", expected: 20},
		} {
			value, _, err := s.cln.GetEffectiveValue(constrainedDefaultSetting.Key(), dynamicconfig.Constraints{Namespace: testCase.namespace})
			s.Require().NoError(err)
			s.Require().Equal(testCase.expected, value)
		}

		s.client.Set(constrainedDefaultSetting.Key().String(), nil)
		value, _, err := s.cln.GetEffectiveValue(constrainedDefaultSetting.Key(), dynamicconfig.Constraints{Namespace: "other"})
		s.Require().NoError(err)
		s.Require().Equal(10, value)
	})

	s.Run("unknown key", func() {
		_, _, err := s.cln.GetEffectiveValue(dynamicconfig.MakeKey(unknownKey), dynamicconfig.Constraints{})
		s.Require().EqualError(err, `unregistered dynamic config key "unknownkey"`)
	})

	s.Run("uses registered default", func() {
		value, _, err := s.cln.GetEffectiveValue(registeredDefaultSetting.Key(), dynamicconfig.Constraints{})
		s.Require().NoError(err)
		s.Equal(10, value)
		s.Equal(20, registeredDefaultSetting.WithDefault(20).Get(s.cln)())
	})

	s.Run("reads configured values once", func() {
		configured := []dynamicconfig.ConstrainedValue{{Value: 42}}
		reads := 0
		client := configValueClientFunc(func(key dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
			s.Equal(singleReadSetting.Key(), key)
			reads++
			if reads == 1 {
				return configured
			}
			return []dynamicconfig.ConstrainedValue{{Value: 99}}
		})
		collection := dynamicconfig.NewCollection(client, log.NewNoopLogger())

		value, values, err := collection.GetEffectiveValue(singleReadSetting.Key(), dynamicconfig.Constraints{})
		s.Require().NoError(err)
		s.Equal(1, reads)
		s.Equal(configured, values)
		s.Equal(42, value)
	})

	s.Run("keeps runtime conversion cache isolated", func() {
		configured := []dynamicconfig.ConstrainedValue{{Value: 42}}
		s.client.Set(conversionSetting.Key().String(), configured)

		value, _, err := s.cln.GetEffectiveValue(conversionSetting.Key(), dynamicconfig.Constraints{})
		s.Require().NoError(err)
		s.Equal(42, value)
		s.Equal(1, conversions)

		runtimeGetter := conversionSetting.Get(s.cln)
		s.Equal(42, runtimeGetter())
		s.Equal(2, conversions)

		value, values, err := s.cln.GetEffectiveValue(conversionSetting.Key(), dynamicconfig.Constraints{})
		s.Require().NoError(err)
		s.Equal(42, value)
		s.Equal(configured, values)
		s.Equal(3, conversions)

		s.Equal(42, runtimeGetter())
		s.Equal(3, conversions)
	})
}

func (s *collectionSuite) TestDescribeSetting() {
	setting := dynamicconfig.NewTaskQueueBoolSetting("describe-task-queue", false, "")

	description, err := s.cln.DescribeSetting(setting.Key())
	s.Require().NoError(err)
	s.Equal("bool", description.ValueType)
	s.Equal(
		"[]Constraints{{Namespace: namespace, TaskQueueName: taskQueue, TaskQueueType: taskQueueType}, "+
			"{Namespace: namespace, TaskQueueName: taskQueue}, {TaskQueueName: taskQueue}, "+
			"{Namespace: namespace}, {}}",
		description.ConstraintDescription,
	)
}

func (s *collectionSuite) TestDescribeSettingNilDefault() {
	setting := dynamicconfig.NewGlobalTypedSettingWithConverter[*int](
		"describe-nil-default",
		func(any) (*int, error) { return nil, nil },
		nil,
		"",
	)

	description, err := s.cln.DescribeSetting(setting.Key())
	s.Require().NoError(err)
	s.Equal("*int", description.ValueType)
}

func (s *collectionSuite) TestGetStringPropertyFnFilteredByNamespace() {
	ns := "testNamespace"
	setting := dynamicconfig.NewNamespaceStringSetting(testGetStringPropertyFilteredByNamespaceKey, "abc", "")
	value := setting.Get(s.cln)
	s.Equal("abc", value(ns))
	s.client.SetValue(testGetStringPropertyFilteredByNamespaceKey, "efg")
	s.Equal("efg", value(ns))
}

func (s *collectionSuite) TestGetStringPropertyFnFilteredByNamespaceID() {
	namespaceID := namespace.ID("testNamespaceID")
	setting := dynamicconfig.NewNamespaceIDStringSetting(testGetStringPropertyFilteredByNamespaceIDKey, "abc", "")
	value := setting.Get(s.cln)
	s.Equal("abc", value(namespaceID))
	s.client.SetValue(testGetStringPropertyFilteredByNamespaceIDKey, "efg")
	s.Equal("efg", value(namespaceID))
}

func (s *collectionSuite) TestGetIntPropertyFilteredByTaskQueueInfo() {
	setting := dynamicconfig.NewTaskQueueIntSetting(testGetIntPropertyFilteredByTaskQueueInfoKey, 10, "")
	namespace := "testNamespace"
	taskQueue := "testTaskQueue"
	value := setting.Get(s.cln)
	s.Equal(10, value(namespace, taskQueue, 0))
	s.client.SetValue(testGetIntPropertyFilteredByTaskQueueInfoKey, 50)
	s.Equal(50, value(namespace, taskQueue, 0))
}

func (s *collectionSuite) TestGetFloat64Property() {
	setting := dynamicconfig.NewGlobalFloatSetting(testGetFloat64PropertyKey, 0.1, "")
	value := setting.Get(s.cln)
	s.InEpsilon(0.1, value(), 1e-10)
	s.client.SetValue(testGetFloat64PropertyKey, 0.01)
	s.InEpsilon(0.01, value(), 1e-10)
	s.client.SetValue(testGetFloat64PropertyKey, int64(123456789))
	s.InEpsilon(float64(123456789), value(), 1e-10)
}

func (s *collectionSuite) TestGetBoolProperty() {
	setting := dynamicconfig.NewGlobalBoolSetting(testGetBoolPropertyKey, true, "")
	value := setting.Get(s.cln)
	s.True(value())
	s.client.SetValue(testGetBoolPropertyKey, false)
	s.False(value())
	s.client.SetValue(testGetBoolPropertyKey, "false")
	s.False(value())
}

func (s *collectionSuite) TestGetBoolPropertyFilteredByNamespaceID() {
	setting := dynamicconfig.NewNamespaceIDBoolSetting(testGetBoolPropertyFilteredByNamespaceIDKey, true, "")
	namespaceID := namespace.ID("testNamespaceID")
	value := setting.Get(s.cln)
	s.True(value(namespaceID))
	s.client.SetValue(testGetBoolPropertyFilteredByNamespaceIDKey, false)
	s.False(value(namespaceID))
}

func (s *collectionSuite) TestGetBoolPropertyFilteredByTaskQueueInfo() {
	setting := dynamicconfig.NewTaskQueueBoolSetting(testGetBoolPropertyFilteredByTaskQueueInfoKey, false, "")
	namespace := "testNamespace"
	taskQueue := "testTaskQueue"
	value := setting.Get(s.cln)
	s.False(value(namespace, taskQueue, 0))
	s.client.SetValue(testGetBoolPropertyFilteredByTaskQueueInfoKey, true)
	s.True(value(namespace, taskQueue, 0))
}

func (s *collectionSuite) TestGetDurationProperty() {
	setting := dynamicconfig.NewGlobalDurationSetting(testGetDurationPropertyKey, 1*time.Second, "")
	value := setting.Get(s.cln)
	s.Equal(time.Second, value())
	s.client.SetValue(testGetDurationPropertyKey, time.Minute)
	s.Equal(time.Minute, value())
	s.client.SetValue(testGetDurationPropertyKey, 33)
	s.Equal(33*time.Second, value())
	s.client.SetValue(testGetDurationPropertyKey, int16(33))
	s.Equal(33*time.Second, value())
	s.client.SetValue(testGetDurationPropertyKey, "33")
	s.Equal(33*time.Second, value())
	s.client.SetValue(testGetDurationPropertyKey, "33h")
	s.Equal(33*time.Hour, value())
	s.client.SetValue(testGetDurationPropertyKey, float32(33.5))
	s.Equal(33*time.Second+500*time.Millisecond, value())
}

func (s *collectionSuite) TestGetDurationPropertyFilteredByNamespace() {
	setting := dynamicconfig.NewNamespaceDurationSetting(testGetDurationPropertyFilteredByNamespaceKey, time.Second, "")
	namespace := "testNamespace"
	value := setting.Get(s.cln)
	s.Equal(time.Second, value(namespace))
	s.client.SetValue(testGetDurationPropertyFilteredByNamespaceKey, time.Minute)
	s.Equal(time.Minute, value(namespace))
}

func (s *collectionSuite) TestGetDurationPropertyFilteredByTaskQueueInfo() {
	setting := dynamicconfig.NewTaskQueueDurationSetting(testGetDurationPropertyFilteredByTaskQueueInfoKey, time.Second, "")
	namespace := "testNamespace"
	taskQueue := "testTaskQueue"
	value := setting.Get(s.cln)
	s.Equal(time.Second, value(namespace, taskQueue, 0))
	s.client.SetValue(testGetDurationPropertyFilteredByTaskQueueInfoKey, time.Minute)
	s.Equal(time.Minute, value(namespace, taskQueue, 0))
}

func (s *collectionSuite) TestGetDurationPropertyFilteredByTaskType() {
	setting := dynamicconfig.NewTaskTypeDurationSetting(testGetDurationPropertyFilteredByTaskTypeKey, time.Second, "")
	taskType := enumsspb.TASK_TYPE_UNSPECIFIED
	value := setting.Get(s.cln)
	s.Equal(time.Second, value(taskType))
	s.client.SetValue(testGetDurationPropertyFilteredByTaskTypeKey, time.Minute)
	s.Equal(time.Minute, value(taskType))
}

func (s *collectionSuite) TestGetDurationPropertyFilteredByChasmTaskType() {
	setting := dynamicconfig.NewChasmTaskTypeDurationSetting(testGetDurationPropertyFilteredByChasmTaskTypeKey, time.Second, "")
	chasmTaskType := "activity.dispatch"
	value := setting.Get(s.cln)
	s.Equal(time.Second, value(chasmTaskType))
	s.client.SetValue(testGetDurationPropertyFilteredByChasmTaskTypeKey, time.Minute)
	s.Equal(time.Minute, value(chasmTaskType))
}

func (s *collectionSuite) TestGetDurationPropertyStructuredDefaults() {
	setting := dynamicconfig.NewTaskQueueDurationSettingWithConstrainedDefault(
		testGetDurationPropertyStructuredDefaults,
		[]dynamicconfig.TypedConstrainedValue[time.Duration]{
			{
				Constraints: dynamicconfig.Constraints{
					Namespace:     "ns2",
					TaskQueueName: "tq2",
				},
				Value: 2 * time.Minute,
			},
			{
				Constraints: dynamicconfig.Constraints{
					TaskQueueName: "tq2",
				},
				Value: 5 * time.Minute,
			},
			{
				Value: 7 * time.Minute,
			},
		},
		"",
	)
	value := setting.Get(s.cln)
	s.Equal(7*time.Minute, value("ns1", "tq1", 0))
	s.Equal(7*time.Minute, value("ns2", "tq1", 0))
	s.Equal(5*time.Minute, value("ns1", "tq2", 0))
	s.Equal(2*time.Minute, value("ns2", "tq2", 0))

	// user-set values should take precedence. defaults are included below in the interleaved
	// precedence order to make the test easier to read
	s.client.Set(testGetDurationPropertyStructuredDefaults, []dynamicconfig.ConstrainedValue{
		{
			Constraints: dynamicconfig.Constraints{
				Namespace:     "ns2",
				TaskQueueName: "tq2",
			},
			Value: 2 * time.Second,
		},
		// {
		//   Constraints: Constraints{
		//     Namespace:     "ns2",
		//     TaskQueueName: "tq2",
		//   },
		//   Value: 2 * time.Minute,
		// },
		// {
		//   Constraints: Constraints{
		//     TaskQueueName: "tq2",
		//   },
		//   Value: 5 * time.Minute,
		// },
		{
			Constraints: dynamicconfig.Constraints{
				Namespace: "ns1",
			},
			Value: 5 * time.Second,
		},
		{
			Value: 7 * time.Second,
		},
		// {
		//   Value: 7 * time.Minute,
		// },
	})

	s.Equal(5*time.Second, value("ns1", "tq1", 0))
	s.Equal(7*time.Second, value("ns2", "tq1", 0))
	s.Equal(5*time.Minute, value("ns1", "tq2", 0))
	s.Equal(2*time.Second, value("ns2", "tq2", 0))
}

func (s *collectionSuite) TestGetMapProperty() {
	def := map[string]any{"testKey": 123}
	setting := dynamicconfig.NewGlobalMapSetting(
		testGetMapPropertyKey,
		def,
		"",
	)
	value := setting.Get(s.cln)
	s.Equal(def, value())
	val := maps.Clone(def)
	val["testKey"] = "321"
	s.client.SetValue(testGetMapPropertyKey, val)
	s.Equal(val, value())
	s.Equal("321", value()["testKey"])
}

func (s *collectionSuite) TestGetTyped() {
	type myFancyType struct {
		Number int
		Names  []string
	}
	def := myFancyType{28, []string{"global", "typed", "setting"}}
	setting := dynamicconfig.NewGlobalTypedSettingWithConverter(
		testGetTypedPropertyKey,
		dynamicconfig.ConvertStructure(myFancyType{-3, nil}), // used if convert is called
		def,
		"",
	)
	get := setting.Get(s.cln)

	s.Run("Default", func() {
		s.Equal(def, get())
	})

	s.Run("Basic", func() {
		// map[string]any is what the yaml library decodes arbitrary data into
		s.client.SetValue(testGetTypedPropertyKey, map[string]any{
			"Number": 39,
			"Names":  []string{"new", "names"},
		})
		s.Equal(myFancyType{
			Number: 39,
			Names:  []string{"new", "names"},
		}, get())
	})

	s.Run("CaseInsensitive", func() {
		s.client.SetValue(testGetTypedPropertyKey, map[string]any{
			"naMES": []string{"case", "insensitive"},
		})
		s.Equal(-3, get().Number) // note the convert default is used here
		s.Equal([]string{"case", "insensitive"}, get().Names)
	})

	s.Run("WrongType", func() {
		s.client.SetValue(testGetTypedPropertyKey, 200)
		s.Equal(def, get())
	})
}

func (s *collectionSuite) TestGetTypedSimpleList() {
	def := []float64{1.5, 1.1, 2.6, 3.7, 6.3}
	setting := dynamicconfig.NewGlobalTypedSettingWithConverter(
		testGetTypedPropertyKey,
		dynamicconfig.ConvertStructure([]float64(nil)),
		def,
		"",
	)
	get := setting.Get(s.cln)

	s.Run("Default", func() {
		s.Equal(def, get())
	})

	s.Run("Basic", func() {
		s.client.SetValue(testGetTypedPropertyKey, []any{19.0, -2.0})
		s.Equal([]float64{19.0, -2.0}, get())
	})

	s.Run("WrongType", func() {
		s.client.SetValue(testGetTypedPropertyKey, []any{88.8, false, -5, "oops"})
		s.Equal(def, get())
	})
}

func (s *collectionSuite) TestGetTypedListOfStruct() {
	type simple struct{ A, B int }
	def := []simple{{1, 5}, {2, 9}}
	setting := dynamicconfig.NewGlobalTypedSettingWithConverter(
		testGetTypedPropertyKey,
		dynamicconfig.ConvertStructure([]simple(nil)),
		def,
		"",
	)
	get := setting.Get(s.cln)

	s.Run("Default", func() {
		s.Equal(def, get())
	})

	s.Run("Basic", func() {
		s.client.SetValue(testGetTypedPropertyKey, []any{
			map[string]any{"A": 12, "B": 6},
			map[string]any{"A": -23, "B": 0},
			map[string]any{"B": 555, "C": "ignored"},
		})
		s.Equal([]simple{{12, 6}, {-23, 0}, {0, 555}}, get())
	})

	s.Run("WrongType", func() {
		s.client.SetValue(testGetTypedPropertyKey, []any{
			map[string]any{"A": false, "B": true},
		})
		s.Equal(def, get())
	})
}

func (s *collectionSuite) TestGetTypedProtoEnum() {
	def := enumspb.ARCHIVAL_STATE_UNSPECIFIED
	setting := dynamicconfig.NewGlobalTypedSetting(
		testGetTypedPropertyKey,
		def,
		"",
	)
	get := setting.Get(s.cln)

	s.Run("Default", func() {
		s.Equal(def, get())
	})

	s.Run("Basic", func() {
		s.client.SetValue(testGetTypedPropertyKey, "ARCHIVAL_STATE_DISABLED")
		s.Equal(enumspb.ARCHIVAL_STATE_DISABLED, get())
	})

	s.Run("CaseInsensitive", func() {
		s.client.SetValue(testGetTypedPropertyKey, "archival_state_disabled")
		s.Equal(enumspb.ARCHIVAL_STATE_DISABLED, get())
	})

	s.Run("NotFound", func() {
		s.client.SetValue(testGetTypedPropertyKey, "some_other_string")
		s.Equal(def, get())
	})

	s.Run("Int", func() {
		s.client.SetValue(testGetTypedPropertyKey, 2)
		s.Equal(enumspb.ARCHIVAL_STATE_ENABLED, get())
	})

	s.Run("WrongType", func() {
		s.client.SetValue(testGetTypedPropertyKey, true)
		s.Equal(def, get())
	})
}

// someEnum is an example type for DynamicConfigParseHook.
type someEnum int32

const (
	someEnumValueUnset someEnum = iota
	someEnumValueOne
	someEnumValueTwo
	someEnumValueThree
)

func (someEnum) DynamicConfigParseHook(s string) (someEnum, error) {
	switch strings.ToLower(s) {
	case "one":
		return someEnumValueOne, nil
	case "two":
		return someEnumValueTwo, nil
	case "three":
		return someEnumValueThree, nil
	default:
		return 0, errors.New("unknown value")
	}
}

func (s *collectionSuite) TestGetGenericParseHook() {
	def := someEnumValueOne
	setting := dynamicconfig.NewGlobalTypedSetting(
		testGetTypedPropertyKey,
		def,
		"",
	)
	get := setting.Get(s.cln)

	s.Run("Default", func() {
		s.Equal(def, get())
	})

	s.Run("Basic", func() {
		s.client.SetValue(testGetTypedPropertyKey, "THRee")
		s.Equal(someEnumValueThree, get())
	})

	s.Run("Missing", func() {
		s.client.SetValue(testGetTypedPropertyKey, "four")
		s.Equal(def, get()) // default since there was a parse error
	})
}

func (s *collectionSuite) TestGetGenericParseHookValue_Struct() {
	type myStruct struct {
		FieldA someEnum
		FieldB someEnum
	}
	def := myStruct{
		FieldA: someEnumValueTwo,
		FieldB: someEnumValueThree,
	}
	setting := dynamicconfig.NewGlobalTypedSetting(
		testGetTypedPropertyKey,
		def,
		"",
	)
	get := setting.Get(s.cln)

	s.Run("Default", func() {
		s.Equal(def, get())
	})

	s.Run("Basic", func() {
		s.client.SetValue(testGetTypedPropertyKey, map[string]any{"fielda": "one"})
		s.Equal(myStruct{
			FieldA: someEnumValueOne,
			FieldB: someEnumValueThree, // from default
		}, get())
	})

	s.Run("Missing", func() {
		s.client.SetValue(testGetTypedPropertyKey, map[string]any{"FieldA": "one", "FieldB": "four"})
		s.Equal(def, get()) // default since there was a parse error
	})
}

func (s *collectionSuite) TestGetIntPropertyFilteredByDestination() {
	setting := dynamicconfig.NewDestinationIntSetting(testGetIntPropertyFilteredByDestinationKey, 10, "")
	namespaceName := "testNamespace"
	destination1 := "testDestination1"
	destination2 := "testDestination2"
	value := setting.Get(s.cln)
	s.Equal(10, value(namespaceName, destination1))
	s.client.Set(testGetIntPropertyFilteredByDestinationKey, []dynamicconfig.ConstrainedValue{
		{
			Constraints: dynamicconfig.Constraints{
				Namespace:   namespaceName,
				Destination: destination1,
			},
			Value: 50,
		},
		{
			Constraints: dynamicconfig.Constraints{
				Namespace: namespaceName,
			},
			Value: 75,
		},
		{
			Constraints: dynamicconfig.Constraints{
				Destination: destination1,
			},
			Value: 90,
		},
		{
			Constraints: dynamicconfig.Constraints{
				Destination: destination2,
			},
			Value: 100,
		},
	})
	s.Equal(50, value(namespaceName, destination1))
	s.Equal(75, value(namespaceName, "testAnotherDestination"))
	s.Equal(90, value("testAnotherNamespace", destination1))
	s.Equal(100, value(namespaceName, destination2)) // priority: destination >>> namespace
	s.Equal(10, value("testAnotherNamespace", "testAnotherDestination"))
}

type (
	subscriptionSuite struct {
		suite.Suite
		client *testSubscribableClient
		cln    *dynamicconfig.Collection
	}

	testSubscribableClient struct {
		lock sync.Mutex
		m    map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue
		subs []dynamicconfig.ClientUpdateFunc
	}
)

var _ dynamicconfig.NotifyingClient = (*testSubscribableClient)(nil)

func TestSubscriptionSuite(t *testing.T) {
	suite.Run(t, new(subscriptionSuite))
}

func (s *subscriptionSuite) SetupSuite() {
	s.client = newTestSubscribableClient()
	logger := log.NewNoopLogger()
	s.cln = dynamicconfig.NewCollection(s.client, logger)
	s.cln.Start()
}

func (s *subscriptionSuite) TearDownSuite() {
	s.cln.Stop()
}

func (s *subscriptionSuite) SetupTest() {
	dynamicconfig.ResetRegistryForTest()
}

func newTestSubscribableClient() *testSubscribableClient {
	return &testSubscribableClient{
		m: make(map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue),
	}
}

func (c *testSubscribableClient) Subscribe(f dynamicconfig.ClientUpdateFunc) func() {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.subs = append(c.subs, f)
	return func() {} // ignore cancel
}

func (c *testSubscribableClient) GetValue(k dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	c.lock.Lock()
	defer c.lock.Unlock()
	return c.m[k]
}

func (c *testSubscribableClient) SetValue(k string, v any) {
	c.Set(k, []dynamicconfig.ConstrainedValue{{Value: v}})
}

func (c *testSubscribableClient) Set(ks string, cvs []dynamicconfig.ConstrainedValue) {
	k := dynamicconfig.MakeKey(ks)
	c.lock.Lock()
	defer c.lock.Unlock()
	c.m[k] = cvs
	for _, f := range c.subs {
		f(map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue{k: cvs})
	}
}

func (s *subscriptionSuite) TestSubscriptionGlobal() {
	setting := dynamicconfig.NewGlobalBoolSetting(testGetBoolPropertyKey, false, "")

	vals := make(chan bool, 1)
	cb := func(newVal bool) { vals <- newVal }
	initial, cancel := setting.Subscribe(s.cln)(cb)

	s.False(initial)

	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{{Value: true}})
	s.Require().Eventually(func() bool { return len(vals) == 1 }, time.Second, time.Millisecond)
	s.True(<-vals)

	s.client.Set(setting.Key().String(), nil) // back to default
	s.Require().Eventually(func() bool { return len(vals) == 1 }, time.Second, time.Millisecond)
	s.False(<-vals)

	cancel()

	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{{Value: true}})
	// no update should be delivered
	time.Sleep(10 * time.Millisecond)
	s.Empty(vals, "should not deliver update")
}

func (s *subscriptionSuite) TestSubscriptionDeliveryOrder() {
	for _, tc := range []struct {
		name    string
		setting interface {
			Key() dynamicconfig.Key
			Subscribe(*dynamicconfig.Collection) dynamicconfig.TypedSubscribable[int]
		}
	}{
		{
			name:    "regular default",
			setting: dynamicconfig.NewGlobalIntSetting("deliveryOrder", 0, ""),
		},
		{
			name: "constrained default",
			setting: dynamicconfig.NewGlobalIntSettingWithConstrainedDefault(
				"deliveryOrderConstrained",
				[]dynamicconfig.TypedConstrainedValue[int]{{Value: 0}},
				"",
			),
		},
	} {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				const updates = 8
				release := make(chan struct{})
				vals := make(chan int, updates)
				_, cancel := tc.setting.Subscribe(s.cln)(func(v int) {
					if v == 1 {
						<-release
					}
					vals <- v
				})
				defer cancel()

				key := tc.setting.Key().String()
				s.client.SetValue(key, 1)
				synctest.Wait() // The first callback is blocked.

				for v := 2; v <= updates; v++ {
					s.client.SetValue(key, v)
				}
				synctest.Wait()
				close(release)
				synctest.Wait()

				close(vals)
				var observed []int
				for v := range vals {
					observed = append(observed, v)
				}
				require.Equal(t, []int{1, updates}, observed)
			})
		})
	}
}

func (s *subscriptionSuite) TestSubscriptionGlobal_DoesNotCallUnchanged() {
	setting := dynamicconfig.NewGlobalBoolSetting(testGetBoolPropertyKey, true, "")
	vals := make(chan bool, 1)
	cb := func(newVal bool) { vals <- newVal }
	initial, _ := setting.Subscribe(s.cln)(cb)
	s.True(initial)
	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{{Value: true}})
	time.Sleep(10 * time.Millisecond)
	s.Empty(vals, "should not deliver update")
}

func (s *subscriptionSuite) TestSubscriptionNamespace() {
	setting := dynamicconfig.NewNamespaceIntSetting(testGetIntPropertyKey, 0, "")

	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: "ns1"}, Value: 1},
		{Constraints: dynamicconfig.Constraints{Namespace: "ns3"}, Value: 3},
	})

	vals1 := make(chan int, 1)
	init1, _ := setting.Subscribe(s.cln)("ns1", func(n int) { vals1 <- n })
	vals2 := make(chan int, 1)
	init2, _ := setting.Subscribe(s.cln)("ns2", func(n int) { vals2 <- n })
	vals3 := make(chan int, 1)
	init3, _ := setting.Subscribe(s.cln)("ns3", func(n int) { vals3 <- n })

	s.Equal(1, init1)
	s.Equal(0, init2)
	s.Equal(3, init3)

	// change ns3 to 33
	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: "ns1"}, Value: 1},
		{Constraints: dynamicconfig.Constraints{Namespace: "ns3"}, Value: 33},
	})

	s.Require().Eventually(func() bool { return len(vals3) == 1 }, time.Second, time.Millisecond)
	s.Equal(33, <-vals3)
	s.Empty(vals1)
	s.Empty(vals2)

	// add ns2
	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: "ns1"}, Value: 1},
		{Constraints: dynamicconfig.Constraints{Namespace: "ns2"}, Value: 2},
		{Constraints: dynamicconfig.Constraints{Namespace: "ns3"}, Value: 33},
	})
	s.Require().Eventually(func() bool { return len(vals2) == 1 }, time.Second, time.Millisecond)
	s.Equal(2, <-vals2)
	s.Empty(vals1)
	s.Empty(vals3)

	// remove ns1 and ns3
	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: "ns2"}, Value: 2},
	})
	s.Require().Eventually(
		func() bool { return len(vals1) == 1 && len(vals3) == 1 },
		time.Second, time.Millisecond)
	s.Equal(0, <-vals1)
	s.Empty(vals2)
	s.Equal(0, <-vals3)
}

func (s *subscriptionSuite) TestSubscriptionWithDefault() {
	baseSetting := dynamicconfig.NewGlobalIntSetting(testGetIntPropertyKey, 0, "")
	setting := baseSetting.WithDefault(100)

	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{{Value: 50}})

	vals := make(chan int, 1)
	init, _ := setting.Subscribe(s.cln)(func(n int) { vals <- n })
	s.Equal(50, init)

	// remove, should get default
	s.client.Set(setting.Key().String(), nil)
	s.Require().Eventually(func() bool { return len(vals) == 1 }, time.Second, time.Millisecond)
	s.Equal(100, <-vals)

	// test nil callback
	v, cancel := setting.Subscribe(s.cln)(nil)
	s.Equal(100, v)
	s.Nil(cancel)
}

func (s *subscriptionSuite) TestSubscriptionConstrainedDefaults() {
	setting := dynamicconfig.NewNamespaceIntSettingWithConstrainedDefault(
		testGetIntPropertyKey,
		[]dynamicconfig.TypedConstrainedValue[int]{
			{Value: 34, Constraints: dynamicconfig.Constraints{Namespace: "special"}},
			{Value: 10}, // no constraints = default for all
		},
		"",
	)

	var normal, special atomic.Int64
	var normalCalls, specialCalls atomic.Int64

	waitFor := func(normalv, specialv, normalc, specialc int) {
		s.EventuallyWithT(func(c *assert.CollectT) {
			assert.Equal(c, normalv, int(normal.Load()))
			assert.Equal(c, specialv, int(special.Load()))
		}, time.Second, time.Millisecond)
		s.Equal(normalc, int(normalCalls.Load()))
		s.Equal(specialc, int(specialCalls.Load()))
	}

	// normal ns
	normalInit, normalCancel := setting.Subscribe(s.cln)("normal", func(v int) { normal.Store(int64(v)); normalCalls.Add(1) })
	normal.Store(int64(normalInit))
	defer normalCancel()
	s.Equal(10, normalInit)

	// special ns
	specialInit, specialCancel := setting.Subscribe(s.cln)("special", func(v int) { special.Store(int64(v)); specialCalls.Add(1) })
	special.Store(int64(specialInit))
	defer specialCancel()
	s.Equal(34, specialInit) // Should get the constrained default for "special"

	// set a value for special
	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{
		{Value: 200, Constraints: dynamicconfig.Constraints{Namespace: "special"}},
	})
	waitFor(10, 200, 0, 1)

	// set a value for normal
	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{
		{Value: 123, Constraints: dynamicconfig.Constraints{Namespace: "normal"}},
	})
	waitFor(123, 34, 1, 2)

	// set a default value
	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{
		{Value: 19},
	})
	waitFor(19, 34, 2, 2)

	// remove values
	s.client.Set(setting.Key().String(), []dynamicconfig.ConstrainedValue{})
	waitFor(10, 34, 3, 2)
}
