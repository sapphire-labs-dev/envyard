package server

import (
	"context"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
)

// entry takes the calls for the entrypoint of what a team has deployed.
type entry struct {
	// open reaches the entrypoint in the cluster, until stop.
	open func(ctx context.Context) (address string, stop func(), err error)

	mu   sync.Mutex
	to   *url.URL
	stop func()
}

// close forgets the way to the entrypoint: there may be another one behind it.
func (e *entry) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stop != nil {
		e.stop()
	}
	e.to, e.stop = nil, nil
}

func (e *entry) target(ctx context.Context) (*url.URL, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.to != nil {
		return e.to, nil
	}
	address, stop, err := e.open(ctx)
	if err != nil {
		return nil, err
	}
	if e.to, err = url.Parse(address); err != nil {
		stop()
		return nil, err
	}
	e.stop = stop
	return e.to, nil
}

func (e *entry) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	to, err := e.target(r.Context())
	if err != nil {
		http.Error(w, "envyard: nothing is up, or it has no entrypoint", http.StatusServiceUnavailable)
		return
	}
	proxy := httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(to)
			p.Out.Host = p.In.Host
			p.SetXForwarded()
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			log.Printf("entrypoint: %v", err)
			e.close() // the next call finds the way again
			http.Error(w, "envyard: the entrypoint did not answer; try again", http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(w, r)
}
