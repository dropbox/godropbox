package sync2

import (
	"container/list"
	"fmt"
	"sync"
	"time"
)

type Semaphore interface {
	// Increment the semaphore counter by one.
	Release()

	// Decrement the semaphore counter by one, and block if counter < 0
	Acquire()

	// Decrement the semaphore counter by one, and block if counter < 0
	// Wait for up to the given duration.  Returns true if did not timeout
	TryAcquire(timeout time.Duration) bool
}

// A simple counting Semaphore.
type boundedSemaphore struct {
	slots chan struct{}
}

// Create a bounded semaphore. The count parameter must be a positive number.
// NOTE: The bounded semaphore will panic if the user tries to Release
// beyond the specified count.
func NewBoundedSemaphore(count uint) Semaphore {
	sem := &boundedSemaphore{
		slots: make(chan struct{}, int(count)),
	}
	for i := 0; i < cap(sem.slots); i++ {
		sem.slots <- struct{}{}
	}
	return sem
}

// Acquire returns on successful acquisition.
func (sem *boundedSemaphore) Acquire() {
	<-sem.slots
}

// TryAcquire returns true if it acquires a resource slot within the
// timeout, false otherwise.
func (sem *boundedSemaphore) TryAcquire(timeout time.Duration) bool {
	if timeout > 0 {
		// Wait until we get a slot or timeout expires.
		tm := time.NewTimer(timeout)
		defer tm.Stop()
		select {
		case <-sem.slots:
			return true
		case <-tm.C:
			// Timeout expired. In very rare cases this might happen even if
			// there is a slot available, e.g. GC pause after we create the timer
			// and select randomly picked this one out of the two available channels.
			// We should do one final immediate check below.
		}
	}

	// Return true if we have a slot available immediately and false otherwise.
	select {
	case <-sem.slots:
		return true
	default:
		return false
	}
}

// Release the acquired semaphore. You must not release more than you
// have acquired.
func (sem *boundedSemaphore) Release() {
	select {
	case sem.slots <- struct{}{}:
	default:
		// slots is buffered. If a send blocks, it indicates a programming
		// error.
		panic(fmt.Errorf("too many releases for boundedSemaphore"))
	}
}

// This returns an unbound counting semaphore with the specified initial count.
// The semaphore counter can be arbitrary large (i.e., Release can be called
// unlimited amount of times).
//
// NOTE: In general, users should use bounded semaphore since it is more
// efficient than unbounded semaphore.
func NewUnboundedSemaphore(initialCount int) Semaphore {
	res := &unboundedSemaphore{
		counter: int64(initialCount),
	}
	return res
}

type unboundedSemaphore struct {
	lock    sync.Mutex
	counter int64
	waiters list.List
}

func (s *unboundedSemaphore) Release() {
	s.lock.Lock()
	s.counter += 1
	for s.counter > 0 && s.waiters.Len() > 0 {
		front := s.waiters.Front()
		s.waiters.Remove(front)
		close(front.Value.(chan struct{}))
		s.counter -= 1
	}
	s.lock.Unlock()
}

func (s *unboundedSemaphore) Acquire() {
	s.acquire(nil)
}

func (s *unboundedSemaphore) TryAcquire(timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	return s.acquire(timer.C)
}

func (s *unboundedSemaphore) acquire(done <-chan time.Time) bool {
	s.lock.Lock()
	if s.counter > 0 {
		s.counter -= 1
		s.lock.Unlock()
		return true
	}

	ready := make(chan struct{})
	waiter := s.waiters.PushBack(ready)
	s.lock.Unlock()

	if done == nil {
		<-ready
		return true
	}

	select {
	case <-ready:
		return true
	case <-done:
		s.lock.Lock()
		defer s.lock.Unlock()

		// Release may have assigned this waiter a token at the same time as
		// the timeout. Prefer that successful acquisition over the timeout.
		select {
		case <-ready:
			return true
		default:
			s.waiters.Remove(waiter)
			return false
		}
	}
}
