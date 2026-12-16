package future

import (
	"context"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/testx/parallelsuite"
)

type (
	futureSuite struct {
		*require.Assertions
		suite.Suite

		future *FutureImpl[int]
		value  int
		err    error
	}

	futureGoSuite struct {
		parallelsuite.Suite[*futureGoSuite]
	}
)

func BenchmarkFutureAvailable(b *testing.B) {
	b.ReportAllocs()

	ctx := context.Background()
	futures := make([]*FutureImpl[any], b.N)
	for n := 0; n < b.N; n++ {
		futures[n] = NewFuture[any]()
	}

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		future := futures[n]
		future.Set(nil, nil)
		_, _ = future.Get(ctx)
	}
}

func BenchmarkFutureGet(b *testing.B) {
	b.ReportAllocs()

	future := NewFuture[any]()
	future.Set(nil, nil)
	ctx := context.Background()
	for n := 0; n < b.N; n++ {
		_, _ = future.Get(ctx)
	}
}

func BenchmarkFutureReady(b *testing.B) {
	b.ReportAllocs()

	future := NewFuture[any]()
	future.Set(nil, nil)
	for n := 0; n < b.N; n++ {
		_ = future.Ready()
	}
}

func TestFutureSuite(t *testing.T) {
	s := new(futureSuite)
	suite.Run(t, s)
}

func TestFutureGoSuite(t *testing.T) {
	parallelsuite.Run(t, &futureGoSuite{})
}

func (s *futureSuite) SetupSuite() {
	s.Assertions = require.New(s.T())
}

func (s *futureSuite) TearDownSuite() {

}

func (s *futureSuite) SetupTest() {
	s.future = NewFuture[int]()
	s.value = 123
	s.err = nil
}

func (s *futureSuite) TearDownTest() {

}

func (s *futureSuite) TestSetGetReady_Sequential() {
	s.False(s.future.Ready())
	s.future.Set(s.value, s.err)

	value, err := s.future.Get(context.Background())
	s.True(s.future.Ready())
	s.Equal(s.value, value)
	s.Equal(s.err, err)
}

func (s *futureGoSuite) TestSetGetReady_Parallel() {
	future := NewFuture[int]()
	wantValue := 123
	numGets := 1024

	startWG := &sync.WaitGroup{}
	startWG.Add(numGets)
	var readers sync.WaitGroup
	readers.Add(numGets)

	s.False(future.Ready())
	s.Go(func(s *futureGoSuite) {
		s.Join(startWG)
		future.Set(wantValue, nil)
	})
	for range numGets {
		s.Go(func(s *futureGoSuite) {
			defer readers.Done()
			s.Join(startWG)

			value, err := future.Get(context.Background())
			s.True(future.Ready())
			s.Equal(wantValue, value)
			s.NoError(err)
		})
		startWG.Done()
	}
	s.Join(&readers)
}

func (s *futureSuite) TestSetReadyGet_Sequential() {
	s.False(s.future.Ready())
	s.future.Set(s.value, s.err)

	s.True(s.future.Ready())
	value, err := s.future.Get(context.Background())
	s.Equal(s.value, value)
	s.Equal(s.err, err)
}

func (s *futureGoSuite) TestSetReadyGet_Parallel() {
	future := NewFuture[int]()
	wantValue := 123
	numGets := 1024

	startWG := &sync.WaitGroup{}
	startWG.Add(numGets)
	var readers sync.WaitGroup
	readers.Add(numGets)

	s.False(future.Ready())
	s.Go(func(s *futureGoSuite) {
		s.Join(startWG)
		future.Set(wantValue, nil)
	})
	for range numGets {
		s.Go(func(s *futureGoSuite) {
			defer readers.Done()
			s.Join(startWG)

			for !future.Ready() {
				runtime.Gosched()
			}

			value, err := future.Get(context.Background())
			s.Equal(wantValue, value)
			s.NoError(err)
		})
		startWG.Done()
	}
	s.Join(&readers)
}

func (s *futureSuite) TestGetWhenContextCanceled() {
	s.False(s.future.Ready())
	s.future.Set(s.value, s.err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	s.True(s.future.Ready())
	value, err := s.future.Get(ctx)
	s.NoError(err, "When .Ready(), .Get() should return the value even if the context is canceled")
	s.Equal(s.value, value)
}

func (s *futureSuite) TestGetIfReady_Sequential() {
	s.False(s.future.Ready())
	_, err := s.future.GetIfReady()
	s.Equal(err, errorFutureNotReady)
	s.future.Set(s.value, s.err)
	value, err := s.future.GetIfReady()
	s.Equal(s.value, value)
	s.Equal(s.err, err)
}
