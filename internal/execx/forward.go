package execx

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

var forwarding = regexp.MustCompile(`Forwarding from 127\.0\.0\.1:(\d+)`)

// Forward opens a port of this machine to a service of the flow and returns its URL. It stays open until stop: ctx is
// only for the time it takes to open.
func (c Cluster) Forward(ctx context.Context, service string, port int) (url string, stop func(), err error) {
	life, end := context.WithCancel(context.WithoutCancel(ctx))
	cmd := command(life, "kubectl", "--context", c.Context(), "-n", k8s.Namespace,
		"port-forward", "svc/"+service, fmt.Sprintf(":%d", port))
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		end()
		return "", nil, err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		end()
		return "", nil, model.Errorf("cannot start kubectl port-forward: %v", err)
	}
	local := make(chan string, 1)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for sc := bufio.NewScanner(stdout); sc.Scan(); {
			if m := forwarding.FindStringSubmatch(sc.Text()); m != nil {
				select {
				case local <- m[1]:
				default: // it says so for every connection address
				}
			}
		}
		_ = cmd.Wait()
	}()
	stop = func() { end(); <-ended }

	select {
	case p := <-local:
		return "http://127.0.0.1:" + p, stop, nil
	case <-ended:
	case <-ctx.Done():
	case <-time.After(20 * time.Second):
	}
	stop()
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	return "", nil, model.Errorf("kubectl port-forward to %s did not start: %s", service, strings.TrimSpace(stderr.String()))
}
