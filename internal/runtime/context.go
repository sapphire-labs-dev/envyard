package runtime

import (
	"context"
	"net/http"
)

func contextWith(r *http.Request, rec *Record) context.Context {
	return context.WithValue(r.Context(), recordKey{}, rec)
}
