package queue

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrFull   = errors.New("queue: full")
	ErrClosed = errors.New("queue: closed")
)

type Policy int

const (
	Block Policy = iota
	Reject
)

// Queue is a bounded FIFO used as the pool's submission buffer.
// Close unblocks waiters; it does not close the underlying channel,
// so a concurrent Send cannot panic.
type Queue[T any] struct {
	ch     chan T
	closed chan struct{}
	once   sync.Once
}

func New[T any](capacity int) *Queue[T] {
	if capacity < 1 {
		capacity = 1
	}
	return &Queue[T]{
		ch:     make(chan T, capacity),
		closed: make(chan struct{}),
	}
}

func (q *Queue[T]) Send(ctx context.Context, item T, policy Policy) error {
	if ctx == nil {
		ctx = context.Background()
	}

	// select picks at random among ready cases, so rule out a closed queue
	// or a finished context before competing for a free slot.
	select {
	case <-q.closed:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if policy == Reject {
		select {
		case <-q.closed:
			return ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		case q.ch <- item:
			return nil
		default:
			return ErrFull
		}
	}

	select {
	case <-q.closed:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case q.ch <- item:
		return nil
	}
}

func (q *Queue[T]) Recv() <-chan T {
	return q.ch
}

func (q *Queue[T]) TryRecv() (T, bool) {
	select {
	case item := <-q.ch:
		return item, true
	default:
		var zero T
		return zero, false
	}
}

func (q *Queue[T]) Close() {
	q.once.Do(func() {
		close(q.closed)
	})
}

func (q *Queue[T]) Closed() <-chan struct{} {
	return q.closed
}

func (q *Queue[T]) Len() int {
	return len(q.ch)
}

func (q *Queue[T]) Cap() int {
	return cap(q.ch)
}
