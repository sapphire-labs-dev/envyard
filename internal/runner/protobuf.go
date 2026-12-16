package runner

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/contract"
	"github.com/sapphire-labs-dev/envyard/internal/jsonmatch"
)

// protobufType is what the Protobuf bodies go with, unless the scenario has another Content-Type.
const protobufType = "application/x-protobuf"

// encode turns the JSON of a request (status 0) or response into Protobuf, when the manifest of the service says that it
// is. A raw body stays as it is.
func (r *Runner) encode(service, method, path string, status int, body *json.RawMessage, raw *[]byte, headers *map[string]string) error {
	e := contract.ProtoEndpoint(r.LW.Services[service], method, path)
	if e == nil || *raw != nil || status >= 400 {
		return nil
	}
	message := e.Request
	if status > 0 {
		message = e.Response
	}
	if message == "" {
		return nil
	}
	v, err := jsonmatch.Decode(string(*body))
	if err != nil {
		return err
	}
	b, err := contract.ProtoEncode(contract.Of(r.LW.Services[service], e.Proto), message, v)
	if err != nil {
		return fmt.Errorf("%s of [%s]: %w", e.Operation, service, err)
	}
	*body, *raw = nil, append([]byte{}, b...)
	setDefault(headers, "Content-Type", protobufType)
	return nil
}

// setDefault adds a header that is not there. The map may be the one of the scenario: it is not changed.
func setDefault(headers *map[string]string, name, value string) {
	out := map[string]string{name: value}
	for k, v := range *headers {
		if strings.EqualFold(k, name) {
			return
		}
		out[k] = v
	}
	*headers = out
}

// readable is the JSON of a Protobuf body, or the body when it is something else.
func (r *Runner) readable(service, proto, message, body string) string {
	if message == "" || body == "" {
		return body
	}
	data := []byte(body)
	if enc, ok := strings.CutPrefix(body, agentapi.BinaryPrefix); ok {
		b, err := base64.StdEncoding.DecodeString(enc)
		if err != nil {
			return body
		}
		data = b
	} else if json.Valid(data) { // the answer of something that stands before the service
		return body
	}
	v, err := contract.ProtoDecode(contract.Of(r.LW.Services[service], proto), message, data)
	if err != nil {
		return body
	}
	b, err := json.Marshal(v)
	if err != nil {
		return body
	}
	return string(b)
}

// records are the requests that a service got, with the Protobuf bodies as JSON.
func (r *Runner) records(service string) ([]agentapi.Record, error) {
	recs, err := r.Agent.Records(service)
	for i := range recs {
		rec := &recs[i]
		e := contract.ProtoEndpoint(r.LW.Services[service], rec.Method, rec.Path)
		if e == nil {
			continue
		}
		if !rec.RequestCut {
			rec.RequestBody = r.readable(service, e.Proto, e.Request, rec.RequestBody)
		}
		if rec.Status < 400 {
			rec.ResponseBody = r.readable(service, e.Proto, e.Response, rec.ResponseBody)
		}
	}
	return recs, err
}

// readResponse turns a Protobuf response into JSON.
func (r *Runner) readResponse(service, method, path string, res *agentapi.HTTPResult) {
	if e := contract.ProtoEndpoint(r.LW.Services[service], method, path); e != nil && res.Status < 400 {
		res.Body = r.readable(service, e.Proto, e.Response, res.Body)
	}
}
