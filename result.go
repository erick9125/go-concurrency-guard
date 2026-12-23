package guard

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"
)

var (
	ErrQueueFull  = errors.New("guard: queue is full")
	ErrPoolClosed = errors.New("guard: pool is closed")
	ErrNilJob     = errors.New("guard: job function is nil")
	ErrPanic      = errors.New("guard: job panicked")
	// ErrJobExited reports a job whose goroutine ended through
	// runtime.Goexit, for example by calling testing.T.FailNow.
	ErrJobExited = errors.New("guard: job exited its goroutine")
)

// PanicError is returned when a job panics and panic recovery is enabled.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("guard: job panicked: %v", e.Value)
}

// Unwrap exposes ErrPanic and, when the job panicked with an error, that error.
func (e *PanicError) Unwrap() []error {
	if cause, ok := e.Value.(error); ok {
		return []error{ErrPanic, cause}
	}
	return []error{ErrPanic}
}

func newPanicError(value any) *PanicError {
	return &PanicError{Value: value, Stack: debug.Stack()}
}

// Result is the typed outcome of a single job.
type Result[T, R any] struct {
	Index    int
	Input    T
	Value    R
	Err      error
	Attempts int
	Duration time.Duration
}

func (r Result[T, R]) OK() bool {
	return r.Err == nil
}

// Future is a handle for a job submitted with Submit.
type Future[T, R any] struct {
	done   chan struct{}
	result Result[T, R]
}

func newFuture[T, R any]() *Future[T, R] {
	return &Future[T, R]{done: make(chan struct{})}
}

func (f *Future[T, R]) complete(result Result[T, R]) {
	f.result = result
	close(f.done)
}

// Wait blocks until the job finishes or ctx is cancelled.
// Cancelling ctx does not cancel the job; use the context passed to Submit.
// Waiting from a job on another job of the same pool can deadlock; see Run.
func (f *Future[T, R]) Wait(ctx context.Context) (Result[T, R], error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-f.done:
		return f.result, nil
	case <-ctx.Done():
		return Result[T, R]{}, ctx.Err()
	}
}

// Done is closed when the job has finished.
func (f *Future[T, R]) Done() <-chan struct{} {
	return f.done
}
