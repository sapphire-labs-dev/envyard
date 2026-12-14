// Package runtime is what Envyard runs inside the cluster: a recording proxy in front of every real
// service and an agent that performs actions and collects observations for `envyard test`. The CLI speaks to it with
// the types of agentapi.
package runtime
