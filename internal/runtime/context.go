package runtime

import (
	"context"
	"net/http"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

func contextWith(r *http.Request, rec *agentapi.Record) context.Context {
	return context.WithValue(r.Context(), recordKey{}, rec)
}
