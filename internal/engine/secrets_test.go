package engine

import (
	"errors"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/secret"
)

func TestErrorsDoNotShowSecrets(t *testing.T) {
	var out strings.Builder
	var events []Event
	e := &Engine{Out: &out, OnEvent: func(ev Event) { events = append(events, ev) }, secrets: secret.Values{"TOKEN": "s3cret"}}
	err := errors.New("a is not ready\n--- end of its log ---\nusing s3cret")
	e.done("f", StageRollout, err)
	if len(events) != 1 || strings.Contains(events[0].Msg, "s3cret") || !strings.Contains(events[0].Msg, "(secret TOKEN)") {
		t.Errorf("%+v", events)
	}
	if got := e.hide(err).Error(); strings.Contains(got, "s3cret") {
		t.Errorf("got %q", got)
	}
	if other := errors.New("x"); e.hide(other) != other || e.hide(nil) != nil {
		t.Error("errors without secrets stay as they are")
	}
}
