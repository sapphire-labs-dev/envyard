package runtime

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// SQS has no way to look at a queue without hiding its messages from the readers. Instead, a recording proxy stands
// in front of the server and the agent takes the messages from the requests that sent them.

const sqsTarget = "AmazonSQS."

// KeepSQSSends is the Keep of that proxy: services ask for messages all the time, and only sending matters.
func KeepSQSSends(r *http.Request, body []byte) bool {
	if t := r.Header.Get("X-Amz-Target"); t != "" {
		return strings.HasPrefix(t, sqsTarget+"SendMessage")
	}
	return bytes.Contains(body, []byte("Action=SendMessage")) || strings.HasPrefix(r.URL.Query().Get("Action"), "SendMessage")
}

type sqsAttribute struct {
	DataType    string
	StringValue string `json:",omitempty"`
	BinaryValue []byte `json:",omitempty"`
}

type sqsMessage struct {
	ID                string                  `json:"Id,omitempty"` // in a batch
	MessageBody       string                  `json:",omitempty"`
	MessageAttributes map[string]sqsAttribute `json:",omitempty"`
	GroupID           string                  `json:"MessageGroupId,omitempty"`
	DeduplicationID   string                  `json:"MessageDeduplicationId,omitempty"`
}

type sqsSendRequest struct {
	QueueURL string `json:"QueueUrl"`
	sqsMessage
	Entries []sqsMessage `json:",omitempty"`
}

// What FIFO queues need besides the attributes; scenarios see them as headers.
const (
	sqsGroup = "MessageGroupId"
	sqsDedup = "MessageDeduplicationId"
)

func (a *Agent) sqsCall(ctx context.Context, action string, in, out any) error {
	if a.SQS == "" {
		return errors.New("there is no sqs in this flow")
	}
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.SQS+"/", bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", sqsTarget+action)
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct{ Message string } // any case
		if _ = json.Unmarshal(body, &e); e.Message == "" {
			e.Message = strings.TrimSpace(string(body))
		}
		return fmt.Errorf("%s: %s", resp.Status, e.Message)
	}
	if out != nil {
		return json.Unmarshal(body, out)
	}
	return nil
}

// handleQueues creates the queues before the services start.
func (a *Agent) handleQueues(w http.ResponseWriter, r *http.Request) {
	var req agentapi.QueuesRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()
	for _, q := range req.Queues {
		in := map[string]any{"QueueName": q}
		if strings.HasSuffix(q, ".fifo") {
			in["Attributes"] = map[string]string{"FifoQueue": "true"}
		}
		for {
			err := a.sqsCall(ctx, "CreateQueue", in, nil)
			if err == nil {
				break
			}
			select {
			case <-ctx.Done():
				fail(w, http.StatusBadGateway, fmt.Errorf("sqs: create queue %s: %w", q, err))
				return
			case <-time.After(300 * time.Millisecond):
			}
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *Agent) sqsSend(ctx context.Context, act agentapi.ProduceAction) error {
	req := sqsSendRequest{QueueURL: a.SQS + "/000000000000/" + act.Topic, sqsMessage: sqsMessage{MessageBody: string(agentapi.Content(act.Value, act.Raw))}}
	if strings.HasSuffix(act.Topic, ".fifo") {
		req.GroupID, req.DeduplicationID = agentapi.AgentName, fmt.Sprint(agentapi.AgentName, "-", time.Now().UnixNano())
	}
	for k, v := range act.Headers {
		switch {
		case k == sqsGroup:
			req.GroupID = v
			continue
		case k == sqsDedup:
			req.DeduplicationID = v
			continue
		case req.MessageAttributes == nil:
			req.MessageAttributes = map[string]sqsAttribute{}
		}
		if strings.HasPrefix(v, agentapi.BinaryPrefix) {
			req.MessageAttributes[k] = sqsAttribute{DataType: "Binary", BinaryValue: headerBytes(v)}
		} else {
			req.MessageAttributes[k] = sqsAttribute{DataType: "String", StringValue: v}
		}
	}
	return a.sqsCall(ctx, "SendMessage", req, nil)
}

// sqsPurge empties every queue.
func (a *Agent) sqsPurge(ctx context.Context) error {
	var list struct{ QueueUrls []string }
	if err := a.sqsCall(ctx, "ListQueues", struct{}{}, &list); err != nil {
		return err
	}
	for _, u := range list.QueueUrls {
		if err := a.sqsCall(ctx, "PurgeQueue", map[string]string{"QueueUrl": u}, nil); err != nil {
			return fmt.Errorf("%s: %w", u, err)
		}
	}
	return nil
}

// sqsProxy is the host of the proxy.
func (a *Agent) sqsProxy() (string, error) {
	if a.SQS == "" {
		return "", errors.New("there is no sqs in this flow")
	}
	u, err := url.Parse(a.SQS)
	if err != nil {
		return "", err
	}
	return u.Hostname(), nil
}

func (a *Agent) sqsMark(ctx context.Context) error {
	host, err := a.sqsProxy()
	if err != nil {
		return err
	}
	return a.clearProxy(ctx, host)
}

func (a *Agent) sqsMessages(ctx context.Context) ([]agentapi.Message, error) {
	host, err := a.sqsProxy()
	if err != nil {
		return nil, err
	}
	recs, err := a.proxyRecords(ctx, host)
	if err != nil {
		return nil, err
	}
	var out []agentapi.Message
	for _, r := range recs {
		out = append(out, sqsSent(r)...)
	}
	return out, nil
}

var sqsFailedXML = regexp.MustCompile(`(?s)<BatchResultErrorEntry>.*?<Id>(.*?)</Id>`)

// sqsSent returns the messages that a recorded request put in a queue. SDKs speak JSON or, the older ones, the query
// protocol (a form).
func sqsSent(r agentapi.Record) []agentapi.Message {
	if r.Status != http.StatusOK {
		return nil
	}
	var req sqsSendRequest
	failed := map[string]bool{}
	if r.RequestHeaders["X-Amz-Target"] != "" {
		if err := json.Unmarshal([]byte(r.RequestBody), &req); err != nil {
			return []agentapi.Message{{Error: "the request cannot be read: " + err.Error(), Time: r.Time, FromIP: r.RemoteIP}}
		}
		var res struct {
			Failed []struct {
				ID string `json:"Id"`
			}
		}
		_ = json.Unmarshal([]byte(r.ResponseBody), &res)
		for _, f := range res.Failed {
			failed[f.ID] = true
		}
	} else {
		req = sqsForm(r)
		for _, m := range sqsFailedXML.FindAllStringSubmatch(r.ResponseBody, -1) {
			failed[m[1]] = true
		}
	}
	entries := req.Entries
	if len(entries) == 0 {
		entries = []sqsMessage{req.sqsMessage}
	}
	var out []agentapi.Message
	for _, e := range entries {
		if e.ID != "" && failed[e.ID] {
			continue
		}
		m := agentapi.Message{Topic: req.QueueURL[strings.LastIndex(req.QueueURL, "/")+1:], Value: e.MessageBody,
			Headers: map[string]string{}, Time: r.Time, FromIP: r.RemoteIP}
		for k, v := range e.MessageAttributes {
			if strings.HasPrefix(v.DataType, "Binary") {
				m.Headers[k] = headerText(v.BinaryValue)
			} else {
				m.Headers[k] = v.StringValue
			}
		}
		if e.GroupID != "" {
			m.Headers[sqsGroup] = e.GroupID
		}
		if e.DeduplicationID != "" {
			m.Headers[sqsDedup] = e.DeduplicationID
		}
		out = append(out, m)
	}
	return out
}

// sqsForm reads a request of the query protocol.
func sqsForm(r agentapi.Record) sqsSendRequest {
	form, _ := url.ParseQuery(r.RequestBody)
	path, query, _ := strings.Cut(r.Path, "?")
	more, _ := url.ParseQuery(query)
	for k, v := range more {
		form[k] = v
	}
	message := func(prefix string) sqsMessage {
		m := sqsMessage{ID: form.Get(prefix + "Id"), MessageBody: form.Get(prefix + "MessageBody"),
			GroupID: form.Get(prefix + sqsGroup), DeduplicationID: form.Get(prefix + sqsDedup),
			MessageAttributes: map[string]sqsAttribute{}}
		for i := 1; ; i++ {
			p := fmt.Sprintf("%sMessageAttribute.%d.", prefix, i)
			name := form.Get(p + "Name")
			if name == "" {
				return m
			}
			at := sqsAttribute{DataType: form.Get(p + "Value.DataType"), StringValue: form.Get(p + "Value.StringValue")}
			at.BinaryValue, _ = base64.StdEncoding.DecodeString(form.Get(p + "Value.BinaryValue"))
			m.MessageAttributes[name] = at
		}
	}
	req := sqsSendRequest{QueueURL: form.Get("QueueUrl"), sqsMessage: message("")}
	if req.QueueURL == "" {
		req.QueueURL = path // also valid: the request goes to the URL of the queue
	}
	for i := 1; ; i++ {
		p := fmt.Sprintf("SendMessageBatchRequestEntry.%d.", i)
		if !form.Has(p + "Id") {
			return req
		}
		req.Entries = append(req.Entries, message(p))
	}
}

// sqsPollEvery is the pause between the attempts of a long poll.
const sqsPollEvery = 100 * time.Millisecond

// SQSHandler is the Handler of the proxy in front of SQS. It records what is sent, and answers the requests that wait
// for messages by asking many times without waiting. The server does not notice that a reader went away while it
// waited (a pod that was replaced): it would give it the next message, which nobody else sees until it times out.
func (p *Proxy) SQSHandler() http.Handler {
	p.Keep = KeepSQSSends
	next := p.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, maxRequest))
		if err != nil {
			return
		}
		wait, body := sqsNoWait(r, body)
		for deadline := time.Now().Add(wait); ; {
			res := &heldResponse{header: http.Header{}, status: http.StatusOK}
			req := r.Clone(r.Context())
			req.Body = io.NopCloser(bytes.NewReader(body))
			next.ServeHTTP(res, req)
			got := res.body.String()
			if res.status != http.StatusOK || !time.Now().Before(deadline) || strings.Contains(got, `"ReceiptHandle"`) || strings.Contains(got, "<ReceiptHandle>") {
				for k, v := range res.header {
					w.Header()[k] = v
				}
				w.WriteHeader(res.status)
				_, _ = w.Write(res.body.Bytes())
				return
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(sqsPollEvery):
			}
		}
	})
}

// sqsNoWait returns how long a request wants to wait for messages, and its body without that.
func sqsNoWait(r *http.Request, body []byte) (time.Duration, []byte) {
	const field = "WaitTimeSeconds"
	if t := r.Header.Get("X-Amz-Target"); t != "" {
		var in map[string]json.RawMessage
		if t != sqsTarget+"ReceiveMessage" || json.Unmarshal(body, &in) != nil {
			return 0, body
		}
		var seconds int
		if json.Unmarshal(in[field], &seconds) != nil || seconds <= 0 {
			return 0, body
		}
		in[field] = json.RawMessage("0")
		out, _ := json.Marshal(in)
		return time.Duration(seconds) * time.Second, out
	}
	form, err := url.ParseQuery(string(body))
	if err != nil || form.Get("Action") != "ReceiveMessage" {
		return 0, body
	}
	seconds, _ := strconv.Atoi(form.Get(field))
	if seconds <= 0 {
		return 0, body
	}
	form.Set(field, "0")
	return time.Duration(seconds) * time.Second, []byte(form.Encode())
}

// heldResponse keeps an answer until it is known to be the one to give.
type heldResponse struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (h *heldResponse) Header() http.Header         { return h.header }
func (h *heldResponse) WriteHeader(status int)      { h.status = status }
func (h *heldResponse) Write(b []byte) (int, error) { return h.body.Write(b) }
