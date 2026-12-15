package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/mongojson"
)

const mongoScheme = "mongodb://"

// keepCollections survive a reset, like keepTables: Mongock records the migrations that ran in them.
var keepCollections = []string{"mongockChangeLog", "mongockLock"}

// mongoDB connects to the database in the path of a mongodb:// URL. Disconnect its client.
func mongoDB(rawURL string) (*mongo.Database, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	cl, err := mongo.Connect(options.Client().ApplyURI(rawURL).SetServerSelectionTimeout(10 * time.Second))
	if err != nil {
		return nil, err
	}
	return cl.Database(strings.TrimPrefix(u.Path, "/")), nil
}

func (a *Agent) handleMongo(w http.ResponseWriter, r *http.Request) {
	var req agentapi.MongoRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	res, err := mongoRun(ctx, req)
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func mongoRun(ctx context.Context, req agentapi.MongoRequest) (agentapi.MongoResult, error) {
	res := agentapi.MongoResult{Documents: []json.RawMessage{}}
	db, err := mongoDB(req.URL)
	if err != nil {
		return res, err
	}
	defer func() { _ = db.Client().Disconnect(context.Background()) }()

	if req.Collection == "" {
		cmd, err := mongojson.Parse([]byte(req.Document))
		if err != nil {
			return res, err
		}
		return res, db.RunCommand(ctx, cmd).Err()
	}

	filter := bson.D{}
	if req.Document != "" {
		if filter, err = mongojson.Parse([]byte(req.Document)); err != nil {
			return res, err
		}
	}
	cur, err := db.Collection(req.Collection).Find(ctx, filter)
	if err != nil {
		return res, err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var d bson.D
		if err := cur.Decode(&d); err != nil {
			return res, err
		}
		b, err := json.Marshal(mongojson.Value(d))
		if err != nil {
			return res, err
		}
		res.Documents = append(res.Documents, b)
	}
	return res, cur.Err()
}

// mongoDeleteAll empties every collection. It does not drop them, because services create their indexes on startup.
func mongoDeleteAll(ctx context.Context, rawURL string, keep []string) error {
	db, err := mongoDB(rawURL)
	if err != nil {
		return err
	}
	defer func() { _ = db.Client().Disconnect(context.Background()) }()
	names, err := mongoCollections(ctx, db)
	if err != nil {
		return err
	}
	for _, n := range except(names, keep) {
		if _, err := db.Collection(n).DeleteMany(ctx, bson.D{}); err != nil {
			return fmt.Errorf("%s: %w", n, err)
		}
	}
	return nil
}

// mongoCollections are those of the services.
func mongoCollections(ctx context.Context, db *mongo.Database) ([]string, error) {
	names, err := db.ListCollectionNames(ctx, bson.D{{Key: "type", Value: "collection"}})
	return slices.DeleteFunc(names, func(n string) bool {
		return strings.HasPrefix(n, "system.") || slices.Contains(keepCollections, n)
	}), err
}
