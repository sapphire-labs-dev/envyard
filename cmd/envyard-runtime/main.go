// Command envyard-runtime runs inside the cluster: `proxy` (recording reverse proxy) or `agent`.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/runtime"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: envyard-runtime proxy|agent")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "proxy":
		p, err := runtime.NewProxy(os.Getenv("TARGET"))
		if err != nil {
			log.Fatal(err)
		}
		traffic := p.Handler()
		if os.Getenv("RECORD") == "sqs" {
			traffic = p.SQSHandler()
		}
		for _, port := range strings.Fields(os.Getenv("TCP")) {
			l, err := net.Listen("tcp", ":"+port)
			if err != nil {
				log.Fatal(err)
			}
			go func() { log.Fatal(runtime.ForwardTCP(l, net.JoinHostPort(p.Target.Hostname(), port))) }()
		}
		listen := env("LISTEN", ":8080")
		admin := env("ADMIN", fmt.Sprintf(":%d", agentapi.AdminPort))
		go func() { log.Fatal(http.ListenAndServe(admin, p.AdminHandler())) }()
		log.Printf("proxy %s -> %s (admin %s)", listen, p.Target, admin)
		log.Fatal(http.ListenAndServe(listen, traffic))
	case "agent":
		var kafka []string
		if k := os.Getenv("KAFKA"); k != "" {
			kafka = strings.Split(k, ",")
		}
		a := runtime.NewAgent(env("NAMESPACE", "envyard"), kafka)
		a.Registry = os.Getenv("SCHEMA_REGISTRY")
		a.S3 = runtime.S3Config{Endpoint: os.Getenv("S3_ENDPOINT"), AccessKey: os.Getenv("S3_ACCESS_KEY"),
			SecretKey: os.Getenv("S3_SECRET_KEY"), Region: os.Getenv("S3_REGION")}
		a.Rabbit, a.SQS = os.Getenv("RABBITMQ"), os.Getenv("SQS")
		if a.Consul = os.Getenv("CONSUL"); a.Consul != "" {
			if err := json.Unmarshal([]byte(env("CONSUL_SERVICES", "[]")), &a.ConsulServices); err != nil {
				log.Fatal("CONSUL_SERVICES: ", err)
			}
			front, err := a.ConsulHandler()
			if err != nil {
				log.Fatal(err)
			}
			go func() { log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", agentapi.ConsulPort), front)) }()
		}
		listen := env("LISTEN", fmt.Sprintf(":%d", agentapi.AgentPort))
		log.Printf("agent on %s (kafka: %v)", listen, kafka)
		log.Fatal(http.ListenAndServe(listen, a.Handler()))
	default:
		fmt.Fprintln(os.Stderr, "unknown mode:", os.Args[1])
		os.Exit(2)
	}
}
