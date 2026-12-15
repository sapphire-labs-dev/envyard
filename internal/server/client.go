package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/history"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Client sends runs to a server.
type Client struct{ URL, Team, Token string }

func (c Client) call(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var in io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		in = bytes.NewReader(b)
	}
	r, err := http.NewRequestWithContext(ctx, method, c.URL+"/t/"+url.PathEscape(c.Team)+"/api/"+path, in)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer "+c.Token)
	r.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		var why struct{ Error string }
		if json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&why); why.Error == "" {
			why.Error = resp.Status
		}
		return nil, model.Errorf("the server answered %d: %s", resp.StatusCode, why.Error)
	}
	return resp, nil
}

// Run starts a run, writes its log and returns how it ended. When ctx ends first, the run is cancelled.
func (c Client) Run(ctx context.Context, req history.Request, out io.Writer) (history.Summary, error) {
	var run history.Summary
	resp, err := c.call(ctx, "POST", "runs", req)
	if err != nil {
		return run, err
	}
	err = json.NewDecoder(resp.Body).Decode(&run)
	resp.Body.Close()
	if err != nil {
		return run, err
	}
	seen, failures := 0, 0 // bytes of the log that were written
	for {
		ended, err := c.follow(ctx, &run, &seen, out)
		if ended {
			return run, nil
		}
		if ctx.Err() != nil {
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if resp, err := c.call(last, "POST", "runs/"+run.ID+"/cancel", struct{}{}); err == nil {
				resp.Body.Close()
			}
			return run, ctx.Err()
		}
		if failures++; failures > 5 {
			return run, fmt.Errorf("the connection with the server was lost: %w", err)
		}
		select { // the run goes on without us: look again
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

// follow reads the updates of a run, until it ends or the connection does. Each time, the log comes from its start.
func (c Client) follow(ctx context.Context, run *history.Summary, seen *int, out io.Writer) (bool, error) {
	resp, err := c.call(ctx, "GET", "runs/"+run.ID+"/stream", nil)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	in, kind, at := bufio.NewReader(resp.Body), "", 0
	for {
		line, err := in.ReadString('\n')
		if err != nil {
			return false, err
		}
		line = strings.TrimRight(line, "\r\n")
		if k, ok := strings.CutPrefix(line, "event: "); ok {
			kind = k
			continue
		}
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		switch kind {
		case "log":
			var text string
			if json.Unmarshal([]byte(data), &text) != nil {
				continue
			}
			if at += len(text); at > *seen {
				_, _ = io.WriteString(out, text[max(0, len(text)-(at-*seen)):])
				*seen = at
			}
		case "end":
			return true, json.Unmarshal([]byte(data), run)
		}
	}
}

// JUnit writes the report of a run to a file.
func (c Client) JUnit(ctx context.Context, id, file string) error {
	resp, err := c.call(ctx, "GET", "runs/"+id+"/junit.xml", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return err
	}
	return os.WriteFile(file, b, 0o644)
}
