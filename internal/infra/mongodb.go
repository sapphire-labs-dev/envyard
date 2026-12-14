package infra

import (
	"fmt"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type mongodb struct{}

const (
	mongoHost = "mongodb"
	mongoPort = 27017
)

// mongoInit makes the server a replica set of one member (transactions and change streams need one) and succeeds
// once it takes writes.
const mongoInit = `try { if (rs.status().myState !== 1) quit(1) } catch (e) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongodb:27017" }] }); quit(1) }`

func (mongodb) Name() string          { return "mongodb" }
func (mongodb) Language() Language    { return Mongo }
func (mongodb) OutputNames() []string { return []string{"database", "host", "port", "url"} }

func (mongodb) Outputs(service, database string) map[string]string {
	db := DatabaseName(service, database)
	return map[string]string{
		"host":     mongoHost,
		"port":     fmt.Sprint(mongoPort),
		"database": db,
		"url":      fmt.Sprintf("mongodb://%s:%d/%s?replicaSet=rs0", mongoHost, mongoPort, db),
	}
}

func (m mongodb) URL(service, database string) string { return m.Outputs(service, database)["url"] }

// Resources ignores the databases: MongoDB creates them on the first write.
func (mongodb) Resources([]string) []k8s.Object {
	c := container(mongoHost, "mongo:8.0", mongoPort, nil,
		[]string{"--replSet", "rs0", "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25"}, "768Mi")
	c["startupProbe"] = k8s.Object{
		"exec":          k8s.Object{"command": []string{"mongosh", "--quiet", "--eval", mongoInit}},
		"periodSeconds": 2, "timeoutSeconds": 15, "failureThreshold": 60,
	}
	d := k8s.Deployment(mongoHost, "infra", mongoHost, c, nil, nil)
	// the member has to reach itself by name before the Service sends traffic to it
	k8s.Pod(d)["hostAliases"] = []any{k8s.Object{"ip": "127.0.0.1", "hostnames": []string{mongoHost}}}
	return []k8s.Object{d, k8s.Service(mongoHost, "infra", mongoHost, mongoPort, mongoPort, 0)}
}

// Contents are the databases of the services.
func (mongodb) Contents(services []*model.LoadedService) []string {
	return databasesOf("mongodb", services)
}

// Reset empties the databases.
func (c mongodb) Reset(f Flow, req *agentapi.ResetRequest) error {
	for _, db := range f.Contents {
		req.Databases = append(req.Databases, c.URL("", db))
	}
	return nil
}
