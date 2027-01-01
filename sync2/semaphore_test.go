package sync2

import (
	"runtime"
	"strings"
	"testing"
	"time"

	. "gopkg.in/check.v1"

	. "github.com/dropbox/godropbox/gocheck2"
)

func Test(t *testing.T) {
	TestingT(t)
}

type SemaphoreSuite struct {
}

var _ = Suite(&SemaphoreSuite{})

func (suite *SemaphoreSuite) TestNonBlockedWait(t *C) {
	c := make(chan bool)
	go func() {
		s := NewUnboundedSemaphore(3)
		for i := 0; i < 3; i++ {
			s.Acquire()
		}
		s.Release()
		s.Acquire()
		c <- true
	}()

	select {
	case <-c:
	case <-time.NewTimer(5 * time.Second).C:
		t.FailNow()
	}
}

func (suite *SemaphoreSuite) TestBlockedWait(t *C) {
	c := make(chan bool)
	s := NewUnboundedSemaphore(0)
	go func() {
		for i := 0; i < 2; i++ {
			s.Acquire()
		}
		c <- true
	}()

	s.Release()

	select {
	case <-c:
		t.FailNow()
	default:
	}

	s.Release()

	select {
	case <-c:
	case <-time.NewTimer(5 * time.Second).C:
		t.FailNow()
	}
}

func (suite *SemaphoreSuite) TestMultipleWaiters(t *C) {
	c := make(chan bool)
	s := NewUnboundedSemaphore(0)
	waiter := func() {
		s.Acquire()
		c <- true
	}
	go waiter()
	go waiter()

	s.Release()

	select {
	case <-c:
	case <-time.NewTimer(5 * time.Second).C:
		t.FailNow()
	}

	s.Release()

	select {
	case <-c:
	case <-time.NewTimer(5 * time.Second).C:
		t.FailNow()
	}

	select {
	case <-c:
		t.FailNow()
	default:
	}

	go waiter()
	go waiter()

	select {
	case <-c:
		t.FailNow()
	default:
	}
	s.Release()
	s.Release()
	select {
	case <-c:
	case <-time.NewTimer(5 * time.Second).C:
		t.FailNow()
	}
	select {
	case <-c:
	case <-time.NewTimer(5 * time.Second).C:
		t.FailNow()
	}
	select {
	case <-c:
		t.FailNow()
	default:
	}
}

func (suite *SemaphoreSuite) TestLotsOfWaiters(t *C) {
	c := make(chan bool, 1000)
	s := NewUnboundedSemaphore(0)
	waiter := func() {
		s.Acquire()
		s.Acquire()
		c <- true
	}
	for i := 0; i < 1000; i++ {
		go waiter()
	}

	for i := 0; i < 2000; i++ {
		s.Release()
	}

	for found := 0; found < 1000; found++ {
		select {
		case <-c:
		case <-time.After(200 * time.Millisecond):
			t.Fatalf("Not all GoRoutines finished in time, Found: %d", found)
		}
	}

	select {
	case <-c:
		t.Fatal("Channel contained more items than possible!")
	default:
	}
}

func (suite *SemaphoreSuite) TestTryAcquire(t *C) {
	s := NewUnboundedSemaphore(0)
	res := s.TryAcquire(time.Millisecond)
	t.Assert(res, IsFalse)
	s.Release()
	res = s.TryAcquire(time.Millisecond)
	t.Assert(res, IsTrue)
}

func TestUnboundedSemaphoreTimeoutsDoNotRetainGoroutines(t *testing.T) {
	const attempts = 12
	sem := NewUnboundedSemaphore(0)
	defer func() {
		for i := 0; i < attempts; i++ {
			sem.Release()
		}
	}()

	for i := 0; i < attempts; i++ {
		if sem.TryAcquire(time.Millisecond) {
			t.Fatalf("attempt %d unexpectedly acquired an empty semaphore", i)
		}
	}
	time.Sleep(20 * time.Millisecond)

	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	stacks := string(buf[:n])
	acquireFrames := strings.Count(stacks, "github.com/dropbox/godropbox/sync2.(*unboundedSemaphore).Acquire(")
	if acquireFrames != 0 {
		t.Fatalf("timed-out calls retained %d goroutines in Acquire", acquireFrames)
	}
}

func BenchmarkUnboundedSemaphoreAcquireRelease(b *testing.B) {
	sem := NewUnboundedSemaphore(1)
	for i := 0; i < b.N; i++ {
		sem.Acquire()
		sem.Release()
	}
}

func BenchmarkUnboundedSemaphoreTryAcquireRelease(b *testing.B) {
	sem := NewUnboundedSemaphore(1)
	for i := 0; i < b.N; i++ {
		if !sem.TryAcquire(time.Second) {
			b.Fatal("failed to acquire available semaphore")
		}
		sem.Release()
	}
}

func TestUnboundedSemaphoreLateReleaseAccounting(t *testing.T) {
	const attempts = 4
	sem := NewUnboundedSemaphore(0)
	for i := 0; i < attempts; i++ {
		if sem.TryAcquire(time.Millisecond) {
			t.Fatal("unexpectedly acquired an empty semaphore")
		}
	}

	for i := 0; i < attempts; i++ {
		sem.Release()
	}
	for i := 0; i < attempts; i++ {
		if !sem.TryAcquire(20 * time.Millisecond) {
			t.Fatalf("late release %d was not available for acquisition", i)
		}
	}
	if sem.TryAcquire(0) {
		t.Fatal("late releases produced an extra acquisition")
	}
}
