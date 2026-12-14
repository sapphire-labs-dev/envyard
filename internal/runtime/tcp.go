package runtime

import (
	"context"
	"io"
	"log"
	"net"
	"time"
)

// ForwardTCP takes every connection of l to an address, byte by byte: whatever the protocol is, it goes through and
// nothing is recorded.
func ForwardTCP(l net.Listener, to string) error {
	dial := retryDial(10 * time.Second)
	for {
		c, err := l.Accept()
		if err != nil {
			return err
		}
		go func() {
			defer c.Close()
			target, err := dial(context.Background(), "tcp", to)
			if err != nil {
				log.Printf("proxy error %s: %v", to, err)
				return
			}
			defer target.Close()
			done := make(chan struct{})
			go func() { pipe(target, c); close(done) }()
			pipe(c, target)
			<-done
		}()
	}
}

// pipe copies until the end of from, and tells to that there is no more: the other way may still have something.
func pipe(to, from net.Conn) {
	if _, err := io.Copy(to, from); err != nil { // the connection is of no more use
		_ = to.Close()
		_ = from.Close()
		return
	}
	if c, ok := to.(*net.TCPConn); ok {
		_ = c.CloseWrite()
	}
}
