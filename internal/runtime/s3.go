package runtime

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// S3Config is where the agent finds the object storage of the flow. Endpoint is host:port, or empty without one.
type S3Config struct {
	Endpoint, AccessKey, SecretKey, Region string
}

// s3State is what each bucket had when the scenario was triggered: only what changes after it counts.
type s3State struct {
	mu    sync.Mutex
	seen  map[string]string // bucket/key -> version
	ours  map[string]string // the same, for what Envyard itself put
	order sync.Mutex        // a put and a mark do not mix
}

const metadataPrefix = "x-amz-meta-"

func (a *Agent) s3() (*minio.Client, error) {
	if a.S3.Endpoint == "" {
		return nil, errors.New("there is no s3 in this flow")
	}
	return minio.New(a.S3.Endpoint, &minio.Options{Region: a.S3.Region, BucketLookup: minio.BucketLookupPath,
		Creds: credentials.NewStaticV4(a.S3.AccessKey, a.S3.SecretKey, "")})
}

// s3Version changes every time an object is written, even with the same content. It needs an object of a listing:
// elsewhere the time has no milliseconds.
func s3Version(o minio.ObjectInfo) string {
	return strings.Trim(o.ETag, `"`) + " " + o.LastModified.UTC().Format(time.RFC3339Nano)
}

// s3Call is the common part of the handlers: they read a request, use the storage and answer with a value.
func s3Call[T any](a *Agent, timeout time.Duration, do func(context.Context, *minio.Client, T) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req T
		if err := decode(r, &req); err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		cl, err := a.s3()
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		res, err := do(ctx, cl, req)
		if err != nil {
			fail(w, http.StatusBadGateway, fmt.Errorf("s3: %w", err))
			return
		}
		writeJSON(w, http.StatusOK, res)
	}
}

// createBuckets runs before the services do. The storage just became ready: it may take a moment to answer.
func (a *Agent) createBuckets(ctx context.Context, cl *minio.Client, req BucketsRequest) (any, error) {
	for _, b := range req.Buckets {
		for {
			exists, err := cl.BucketExists(ctx, b)
			if err == nil && !exists {
				err = cl.MakeBucket(ctx, b, minio.MakeBucketOptions{Region: a.S3.Region})
			}
			if err == nil {
				break
			}
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("create bucket %s: %w", b, err)
			case <-time.After(300 * time.Millisecond):
			}
		}
	}
	return struct{}{}, nil
}

func (a *Agent) putObject(ctx context.Context, cl *minio.Client, req PutObject) (any, error) {
	body := headerBytes(req.Body)
	return struct{}{}, a.store(ctx, cl, req, bytes.NewReader(body), int64(len(body)))
}

// FileTimeout is how long an object may take to be written from a file.
const FileTimeout = 5 * time.Minute

// handlePutFile writes the body of the request as the object that ?object= describes.
func (a *Agent) handlePutFile(w http.ResponseWriter, r *http.Request) {
	var o PutObject
	if err := json.Unmarshal([]byte(r.URL.Query().Get("object")), &o); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	cl, err := a.s3()
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), FileTimeout)
	defer cancel()
	if err := a.store(ctx, cl, o, r.Body, r.ContentLength); err != nil {
		fail(w, http.StatusBadGateway, fmt.Errorf("s3: %w", err))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// store writes an object and remembers that it was not a service.
func (a *Agent) store(ctx context.Context, cl *minio.Client, req PutObject, body io.Reader, size int64) error {
	opt := minio.PutObjectOptions{ContentType: req.ContentType, UserMetadata: map[string]string{},
		PartSize: 5 << 20, NumThreads: 1} // what is kept in memory of a big one
	for k, v := range req.Headers {
		if strings.EqualFold(k, "Content-Type") {
			opt.ContentType = v
			continue
		}
		opt.UserMetadata[k] = v
	}
	a.objects.order.Lock()
	defer a.objects.order.Unlock()
	if _, err := cl.PutObject(ctx, req.Bucket, req.Key, body, size, opt); err != nil {
		return err
	}
	// a service may already have moved or deleted it: then there is nothing to tell apart
	for o := range cl.ListObjects(ctx, req.Bucket, minio.ListObjectsOptions{Recursive: true, Prefix: req.Key}) {
		if o.Err != nil {
			return o.Err
		}
		if o.Key == req.Key {
			a.objects.mu.Lock()
			if a.objects.ours == nil {
				a.objects.ours = map[string]string{}
			}
			a.objects.ours[req.Bucket+"/"+o.Key] = s3Version(o)
			a.objects.mu.Unlock()
			break
		}
	}
	return nil
}

func (a *Agent) markBuckets(ctx context.Context, cl *minio.Client, req BucketsRequest) (any, error) {
	a.objects.order.Lock()
	defer a.objects.order.Unlock()
	seen := map[string]string{}
	for _, b := range req.Buckets {
		for o := range cl.ListObjects(ctx, b, minio.ListObjectsOptions{Recursive: true}) {
			if o.Err != nil {
				return nil, o.Err
			}
			seen[b+"/"+o.Key] = s3Version(o)
		}
	}
	a.objects.mu.Lock()
	defer a.objects.mu.Unlock()
	a.objects.seen, a.objects.ours = seen, map[string]string{}
	return struct{}{}, nil
}

// changedObjects returns the objects written since the mark whose key matches, oldest first.
func (a *Agent) changedObjects(ctx context.Context, cl *minio.Client, req ObjectsRequest) (any, error) {
	res := ObjectsResult{Objects: []Object{}}
	prefix, _, _ := strings.Cut(req.Key, "*")
	for o := range cl.ListObjects(ctx, req.Bucket, minio.ListObjectsOptions{Recursive: true, Prefix: prefix}) {
		if o.Err != nil {
			return nil, o.Err
		}
		id, version := req.Bucket+"/"+o.Key, s3Version(o)
		a.objects.mu.Lock()
		old, ours := a.objects.seen[id] == version, a.objects.ours[id] == version
		a.objects.mu.Unlock()
		if old || !model.Matches(req.Key, o.Key) {
			continue
		}
		obj := Object{Key: o.Key, Time: o.LastModified, Mine: ours}
		if err := readObject(ctx, cl, req.Bucket, &obj); err != nil {
			if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
				continue // deleted in the meantime
			}
			return nil, err
		}
		res.Objects = append(res.Objects, obj)
	}
	slices.SortStableFunc(res.Objects, func(x, y Object) int { return x.Time.Compare(y.Time) })
	return res, nil
}

func readObject(ctx context.Context, cl *minio.Client, bucket string, obj *Object) error {
	body, err := cl.GetObject(ctx, bucket, obj.Key, minio.GetObjectOptions{})
	if err != nil {
		return err
	}
	defer body.Close()
	info, err := body.Stat()
	if err != nil {
		return err
	}
	obj.Headers = map[string]string{"Content-Type": info.ContentType}
	for k, v := range info.UserMetadata {
		k = strings.ToLower(k)
		obj.Headers[metadataPrefix+strings.TrimPrefix(k, metadataPrefix)] = v
	}
	if info.Size > maxBody {
		obj.Error = fmt.Sprintf("it has %d bytes: only objects up to %d can be compared", info.Size, maxBody)
		return nil
	}
	b, err := io.ReadAll(body)
	obj.Body = headerText(b)
	return err
}

// emptyBuckets deletes every object; the buckets stay.
func emptyBuckets(ctx context.Context, cl *minio.Client) error {
	buckets, err := cl.ListBuckets(ctx)
	if err != nil {
		return err
	}
	for _, b := range buckets {
		for o := range cl.ListObjects(ctx, b.Name, minio.ListObjectsOptions{Recursive: true}) {
			if o.Err != nil {
				return o.Err
			}
			if err := cl.RemoveObject(ctx, b.Name, o.Key, minio.RemoveObjectOptions{}); err != nil {
				return fmt.Errorf("%s/%s: %w", b.Name, o.Key, err)
			}
		}
	}
	return nil
}

// ObjectText is the content of a JSON value as Envyard puts it in an object, and its content type: a string is
// the content itself (base64:... for binary), anything else is written as JSON.
func ObjectText(v any) (text, contentType string) {
	if s, ok := v.(string); ok {
		if strings.HasPrefix(s, binaryPrefix) {
			return s, "application/octet-stream"
		}
		return s, "text/plain; charset=utf-8"
	}
	b, _ := json.Marshal(v)
	return string(b), "application/json"
}

// contentTypes do not come from the system: they would be different on each machine.
var contentTypes = map[string]string{
	".pdf": "application/pdf", ".json": "application/json", ".xml": "application/xml", ".zip": "application/zip",
	".gz": "application/gzip", ".csv": "text/csv", ".txt": "text/plain; charset=utf-8", ".html": "text/html; charset=utf-8",
	".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif", ".webp": "image/webp", ".svg": "image/svg+xml",
}

// ContentTypeOf is the Content-Type of a file, by its name.
func ContentTypeOf(name string) string {
	return cmp.Or(contentTypes[strings.ToLower(filepath.Ext(name))], "application/octet-stream")
}
