package queue

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSendReceive(t *testing.T) {
	q := New[int](2)
	if err := q.Send(context.Background(), 7, Block); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-q.Recv():
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for item")
	}
}

func TestRejectWhenFull(t *testing.T) {
	q := New[int](1)
	if err := q.Send(context.Background(), 1, Reject); err != nil {
		t.Fatal(err)
	}
	err := q.Send(context.Background(), 2, Reject)
	if !errors.Is(err, ErrFull) {
		t.Fatalf("err = %v, want ErrFull", err)
	}
}

func TestBlockHonorsContext(t *testing.T) {
	q := New[int](1)
	if err := q.Send(context.Background(), 1, Block); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := q.Send(ctx, 2, Block)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
}

func TestCloseUnblocksSend(t *testing.T) {
	q := New[int](1)
	if err := q.Send(context.Background(), 1, Block); err != nil {
		t.Fatal(err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- q.Send(context.Background(), 2, Block)
	}()

	time.Sleep(20 * time.Millisecond)
	q.Close()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked send was not unblocked by Close")
	}
}
