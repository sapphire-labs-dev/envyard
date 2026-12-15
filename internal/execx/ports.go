package execx

import (
	"net"
	"strconv"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// portsTried is how far FreePort looks.
const portsTried = 100

// FreePort is the port that somebody chose, which has to be free, or the first free one from another when they did not
// (0). What is the setting that chooses it.
func FreePort(chosen, from int, what string) (int, error) {
	if chosen != 0 {
		if !free(chosen) {
			return 0, model.Errorf("the port %d (%s) is in use by another program: stop it or choose another port", chosen, what)
		}
		return chosen, nil
	}
	for p := from; p < from+portsTried && p <= 65535; p++ {
		if free(p) {
			return p, nil
		}
	}
	return 0, model.Errorf("no free port from %d to %d: choose one with %s", from, from+portsTried-1, what)
}

// free also tries to connect: Windows lets two programs listen on a port when one of them does it on every address.
func free(port int) bool {
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	if c, err := net.DialTimeout("tcp", address, 200*time.Millisecond); err == nil {
		_ = c.Close()
		return false
	}
	l, err := net.Listen("tcp", address)
	if err != nil {
		return false
	}
	_ = l.Close()
	return true
}
