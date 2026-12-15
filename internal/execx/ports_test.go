package execx

import (
	"net"
	"strings"
	"testing"
)

func TestFreePort(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	used := l.Addr().(*net.TCPAddr).Port
	if _, err := FreePort(used, 1, "cluster.hostPort"); err == nil || !strings.Contains(err.Error(), "(cluster.hostPort) is in use") {
		t.Errorf("a chosen port must be free: %v", err)
	}
	if p, err := FreePort(0, used, "x"); err != nil || p <= used {
		t.Errorf("got %d %v after %d", p, err, used)
	}
}

func TestPortOf(t *testing.T) {
	for answer, want := range map[string]int{"127.0.0.1:30080": 30080, "0.0.0.0:81\n[::]:81": 81, "": 0} {
		if got := portOf(answer); got != want {
			t.Errorf("%q: %d", answer, got)
		}
	}
}
