package runtime

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// handleTopics creates topics before the services run.
func (a *Agent) handleTopics(w http.ResponseWriter, r *http.Request) {
	var req agentapi.TopicsRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	cl, err := a.client()
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	// Kafka just became ready: its address may take a moment to be routed to it.
	for {
		err := cl.Ping(ctx)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			fail(w, http.StatusBadGateway, fmt.Errorf("kafka does not answer: %w", err))
			return
		case <-time.After(300 * time.Millisecond):
		}
	}

	var res agentapi.TopicsResult
	for topic, n := range req.Topics {
		_, err := adm.CreateTopic(ctx, int32(n), 1, nil, topic)
		if errors.Is(err, kerr.TopicAlreadyExists) {
			var warning string
			if warning, err = growTopic(ctx, adm, topic, n); warning != "" {
				res.Warnings = append(res.Warnings, warning)
			}
		}
		if err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("create topic %s: %w", topic, err))
			return
		}
	}
	slices.Sort(res.Warnings)
	writeJSON(w, http.StatusOK, res)
}

// growTopic adds the partitions an existing topic lacks. Kafka cannot remove any: that is a warning.
func growTopic(ctx context.Context, adm *kadm.Client, topic string, n int) (string, error) {
	topics, err := adm.ListTopics(ctx, topic)
	if err != nil {
		return "", err
	}
	have := len(topics[topic].Partitions)
	if have > n {
		return fmt.Sprintf("topic %s already has %d partitions, not %d: Kafka cannot remove them "+
			"(run 'envyard down' to start over)", topic, have, n), nil
	}
	if have == n {
		return "", nil
	}
	res, err := adm.UpdatePartitions(ctx, n, topic)
	if err != nil {
		return "", err
	}
	return "", res[topic].Err
}

// handleConsumers tells which services are not reading their topics yet.
func (a *Agent) handleConsumers(w http.ResponseWriter, r *http.Request) {
	var req agentapi.ConsumersRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	pods, err := a.pods(ctx)
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	cl, err := a.client()
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	topics, err := adm.ListTopics(ctx, topicsOf(req.Consumers)...)
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	partitions := map[string]int{}
	for name, t := range topics {
		partitions[name] = len(t.Partitions)
	}
	described, err := adm.DescribeGroups(ctx)
	if err != nil {
		fail(w, http.StatusBadGateway, err)
		return
	}
	groups := groupsOf(described)
	for name, ids := range gone(groups, pods) {
		leave(ctx, cl, name, ids)
	}
	writeJSON(w, http.StatusOK, agentapi.ConsumersResult{Pending: pendingConsumers(req.Consumers, pods, groups, partitions)})
}

// gone are the members of each group whose pod is not there any more. Kafka Streams does not say that it leaves, so its
// partitions would stay with the old pod until the session ends, 45 s later.
func gone(groups []group, pods []pod) map[string][]string {
	here := map[string]bool{}
	for _, p := range pods {
		here[p.ip] = true
	}
	out := map[string][]string{}
	for _, g := range groups {
		for _, m := range g.members {
			if ip := net.ParseIP(m.ip); ip != nil && !ip.IsLoopback() && !here[m.ip] {
				out[g.name] = append(out[g.name], m.id)
			}
		}
	}
	return out
}

// leave takes members out of a group. If Kafka does not accept it, their session ends by itself.
func leave(ctx context.Context, cl *kgo.Client, group string, ids []string) {
	req := kmsg.NewPtrLeaveGroupRequest()
	req.Group = group
	for _, id := range ids {
		m := kmsg.NewLeaveGroupRequestMember()
		m.MemberID = id
		req.Members = append(req.Members, m)
	}
	if _, err := req.RequestWith(ctx, cl); err != nil {
		log.Printf("cannot take %d member(s) out of the group %s: %v", len(ids), group, err)
	}
}

// topicsOf are the topics of some consumers, once each: the client takes a repeated one for a topic that Kafka left out.
func topicsOf(consumers []agentapi.Consumer) []string {
	var out []string
	for _, c := range consumers {
		out = append(out, c.Topic)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// group is a consumer group, as far as readiness goes.
type group struct {
	name    string
	stable  bool
	members []member
}

type member struct {
	id       string
	ip       string
	assigned map[string][]int32
}

func groupsOf(described kadm.DescribedGroups) []group {
	var out []group
	for _, g := range described.Sorted() {
		if g.Err != nil {
			continue
		}
		v := group{name: g.Group, stable: g.State == "Stable"}
		for _, m := range g.Members {
			mv := member{id: m.MemberID, ip: strings.TrimPrefix(m.ClientHost, "/"), assigned: map[string][]int32{}}
			if as, ok := m.Assigned.AsConsumer(); ok {
				for _, t := range as.Topics {
					mv.assigned[t.Topic] = t.Partitions
				}
			}
			v.members = append(v.members, mv)
		}
		out = append(out, v)
	}
	return out
}

// pendingConsumers returns the consumers that would miss a message published now. A service reads a topic when
// one of its groups has every partition with its running pod. A pod that is gone keeps its partitions until its
// session times out, so a ready service may still be reading nothing.
func pendingConsumers(want []agentapi.Consumer, pods []pod, groups []group, partitions map[string]int) []string {
	var out []string
	for _, c := range want {
		ips := map[string]bool{}
		for _, p := range pods {
			if p.service == c.Service && !p.stopping {
				ips[p.ip] = true
			}
		}
		switch {
		case len(ips) == 0:
			out = append(out, fmt.Sprintf("%s has no running pod", c.Service))
			continue
		case partitions[c.Topic] == 0:
			out = append(out, fmt.Sprintf("topic (%s) that %s consumes does not exist", c.Topic, c.Service))
			continue
		}
		if !slices.ContainsFunc(groups, func(g group) bool { return g.reads(c.Topic, partitions[c.Topic], ips) }) {
			out = append(out, fmt.Sprintf("%s is not reading (%s) yet", c.Service, c.Topic))
		}
	}
	return out
}

// reads tells whether the pods with these IPs have all the partitions of a topic.
func (g group) reads(topic string, partitions int, ips map[string]bool) bool {
	assigned := map[int32]bool{}
	for _, m := range g.members {
		if ips[m.ip] {
			for _, n := range m.assigned[topic] {
				assigned[n] = true
			}
		}
	}
	return g.stable && len(assigned) >= partitions
}
