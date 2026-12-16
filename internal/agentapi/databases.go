package agentapi

import (
	"encoding/json"
)

// SQLRequest runs a statement on a database; Query returns rows.
type SQLRequest struct {
	URL    string `json:"url"` // postgres://, mysql:// or crate://user:pass@host:port/db
	SQL    string `json:"sql"`
	Query  bool   `json:"query"`
	Script bool   `json:"script,omitempty"` // many statements, separated by semicolons; MySQL always takes them
}

// SQLResult holds the rows of a query (column -> value) or the affected row count.
type SQLResult struct {
	Rows     []map[string]any `json:"rows,omitempty"`
	Affected int64            `json:"affected"`
}

// MongoRequest reads the documents of a collection or, without one, runs a command on the database.
type MongoRequest struct {
	URL        string `json:"url"` // mongodb://host:port/db
	Collection string `json:"collection,omitempty"`
	Document   string `json:"document,omitempty"` // Extended JSON: the filter (default: all) or the command
}

// MongoResult holds the documents found, as JSON.
type MongoResult struct {
	Documents []json.RawMessage `json:"documents"`
}
