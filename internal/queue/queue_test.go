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

func TestSendNeverUsesFreeSlotWhenDone(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name    string
		policy  Policy
		ctx     context.Context
		close   bool
		wantErr error
	}{
		{"block cancelled", Block, cancelled, false, context.Canceled},
		{"block closed", Block, context.Background(), true, ErrClosed},
		{"reject cancelled", Reject, cancelled, false, context.Canceled},
		{"reject closed", Reject, context.Background(), true, ErrClosed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := New[int](200)
			if tt.close {
				q.Close()
			}
			for i := 0; i < 200; i++ {
				if err := q.Send(tt.ctx, i, tt.policy); !errors.Is(err, tt.wantErr) {
					t.Fatalf("send %d err = %v, want %v", i, err, tt.wantErr)
				}
			}
		})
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
