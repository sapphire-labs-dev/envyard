package runtime

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestReachWaitsForAnAddress(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()

	short, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := reach(short, addr); err == nil {
		t.Fatal("nobody listens there")
	}

	go func() {
		time.Sleep(300 * time.Millisecond)
		if l, err := net.Listen("tcp", addr); err == nil {
			t.Cleanup(func() { l.Close() })
		}
	}()
	long, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := reach(long, addr); err != nil {
		t.Error(err)
	}
}
