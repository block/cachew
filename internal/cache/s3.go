package cache

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/alecthomas/errors"
	"github.com/minio/minio-go/v7"

	"github.com/block/cachew/internal/httputil"
	"github.com/block/cachew/internal/logging"
	"github.com/block/cachew/internal/s3client"
)

// RegisterS3 registers the S3 cache backend.
//
// The clientProvider supplies the shared minio client constructed from the global s3 config block.
func RegisterS3(r *Registry, clientProvider s3client.ClientProvider) {
	Register(
		r,
		"s3",
		"Caches objects in S3",
		func(ctx context.Context, config S3Config) (*S3, error) {
			return NewS3(ctx, config, clientProvider)
		},
	)
}

// S3Config contains cache-specific S3 settings.
//
// Connection parameters (endpoint, region, SSL, credentials) come from the global s3client.Config block, shared via
// the s3client.ClientProvider.
type S3Config struct {
	Bucket              string        `hcl:"bucket" help:"S3 bucket name."`
	MaxTTL              time.Duration `hcl:"max-ttl,optional" help:"Maximum time-to-live for entries in the S3 cache (defaults to 1 hour)." default:"1h"`
	UploadConcurrency   uint          `hcl:"upload-concurrency,optional" help:"Number of concurrent workers for multi-part uploads (0 = use all CPU cores, defaults to 4)." default:"4"`
	UploadPartSizeMB    uint          `hcl:"upload-part-size-mb,optional" help:"Size of each part for multi-part uploads in megabytes (defaults to 16MB, minimum 5MB)." default:"16"`
	DownloadConcurrency uint          `hcl:"download-concurrency,optional" help:"Number of concurrent range-GET workers for downloads (defaults to 8)." default:"8"`
	DownloadPartSizeMB  uint          `hcl:"download-part-size-mb,optional" help:"Size of each parallel range-GET request in megabytes (defaults to 32MB)." default:"32"`
}

// S3 is a Cache that stores objects in a bucket, with mutable headers and expiry in companion .meta objects.
type S3 struct {
	logger         *slog.Logger
	config         S3Config
	namespace      Namespace
	client         *minio.Client
	companionGrace time.Duration
}

// s3CompanionGrace bounds the gap between a data object landing and its companion write.
//
// The companion is one small PUT, normally milliseconds, so this generous bound serves only provably orphaned objects
// without a matching companion.
const s3CompanionGrace = 15 * time.Minute

var _ Cache = (*S3)(nil)

// s3Meta stores mutable metadata in a companion object, avoiding server-side copies to update headers or expiry.
//
// Data and companion are written non-atomically, so concurrent writers can interleave. Tag, stamped on both, lets
// readers detect a mismatch (see statAndHeaders) and treat it as a cache miss.
type s3Meta struct {
	Headers   http.Header `json:"headers,omitempty"`
	ExpiresAt time.Time   `json:"expires_at"`
	Tag       string      `json:"tag,omitempty"`
}

// s3TagMetadataKey is the data object's user-metadata key holding the tag that must match s3Meta.Tag.
//
// Objects written before tagging carry no tag on either object, so an empty-to-empty comparison keeps them readable.
const s3TagMetadataKey = "Tag"

// s3SlidingExpiryMetadataKey marks objects created with the default TTL, the only ones reads extend.
//
// An explicit TTL bounds staleness (e.g. git bundles), so it is a hard expiry.
const s3SlidingExpiryMetadataKey = "Sliding-Expiry"

// s3MaxUserMetadataSize is S3's limit on the combined size of an object's user metadata keys and values.
//
// PutObject fails if it is exceeded.
const s3MaxUserMetadataSize = 2048

// s3EssentialHeaders are kept, with X-Cachew-* headers, when the full header set doesn't fit in S3 user metadata.
var s3EssentialHeaders = []string{ //nolint:gochecknoglobals
	"Content-Type", "Content-Encoding", "Content-Disposition", "Content-Language",
	"Cache-Control", ETagKey, "Last-Modified",
}

// s3UserMetadata encodes the tag, expiry mode and headers as data object user metadata.
//
// Oversized upstream headers are reduced to those needed to serve the object.
func s3UserMetadata(tag string, slidingExpiry bool, headers http.Header) (map[string]string, error) {
	metadata := map[string]string{s3TagMetadataKey: tag}
	if slidingExpiry {
		metadata[s3SlidingExpiryMetadataKey] = "true"
	}
	if len(headers) == 0 {
		return metadata, nil
	}
	essential := make(http.Header)
	for _, name := range s3EssentialHeaders {
		if values := headers.Values(name); len(values) > 0 {
			essential[http.CanonicalHeaderKey(name)] = values
		}
	}
	for name, values := range headers {
		if strings.HasPrefix(http.CanonicalHeaderKey(name), "X-Cachew-") {
			essential[name] = values
		}
	}
	for _, candidate := range []http.Header{headers, essential} {
		headersJSON, err := json.Marshal(candidate)
		if err != nil {
			return nil, errors.Errorf("failed to marshal headers: %w", err)
		}
		metadata["Headers"] = string(headersJSON)
		size := 0
		for k, v := range metadata {
			size += len("x-amz-meta-") + len(k) + len(v)
		}
		if size <= s3MaxUserMetadataSize {
			return metadata, nil
		}
	}
	return nil, errors.Errorf("headers exceed S3 user metadata limit of %d bytes", s3MaxUserMetadataSize)
}

func newS3Tag() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", errors.Wrap(err, "generate tag")
	}
	return hex.EncodeToString(buf[:]), nil
}

// NewS3 creates a new S3-based cache instance backed by S3-compatible object storage.
//
// The shared clientProvider supplies a minio-go client, lighter than the AWS SDK; config supplies bucket, TTL and
// upload tuning. Headers and expiry live in object user metadata and a companion .meta object.
func NewS3(ctx context.Context, config S3Config, clientProvider s3client.ClientProvider) (*S3, error) {
	// Set defaults and validate configuration
	if config.UploadConcurrency == 0 {
		// #nosec G115 -- n is guaranteed >= 1. I was unable to satisfy all linters.
		config.UploadConcurrency = uint(max(runtime.NumCPU(), 1))
	}

	if config.UploadPartSizeMB < 5 {
		return nil, errors.New("upload-part-size-mb must be at least 5MB (S3 minimum part size)")
	}

	if config.DownloadConcurrency == 0 {
		config.DownloadConcurrency = 8
	}

	if config.DownloadPartSizeMB == 0 {
		config.DownloadPartSizeMB = 32
	}

	client, err := clientProvider()
	if err != nil {
		return nil, errors.Errorf("failed to obtain shared S3 client: %w", err)
	}

	logging.FromContext(ctx).InfoContext(ctx, "Constructing S3 cache",
		"endpoint", client.EndpointURL(), "bucket", config.Bucket,
		"max-ttl", config.MaxTTL,
		"upload-concurrency", config.UploadConcurrency, "upload-part-size-mb", config.UploadPartSizeMB,
		"download-concurrency", config.DownloadConcurrency, "download-part-size-mb", config.DownloadPartSizeMB)

	// Verify bucket exists
	exists, err := client.BucketExists(ctx, config.Bucket)
	if err != nil {
		return nil, errors.Errorf("failed to check if bucket exists: %w", err)
	}
	if !exists {
		return nil, errors.Errorf("bucket %s does not exist", config.Bucket)
	}

	return &S3{
		logger:         logging.FromContext(ctx),
		config:         config,
		client:         client,
		companionGrace: s3CompanionGrace,
	}, nil
}

func (s *S3) String() string {
	return fmt.Sprintf("s3:%s/%s", s.client.EndpointURL().Host, s.config.Bucket)
}

// Close is a no-op because the minio client is owned by the s3client.ClientProvider.
func (s *S3) Close() error {
	return nil
}

func (s *S3) keyToPath(namespace Namespace, key Key) string {
	hexKey := key.String()
	prefix := ""

	if namespace != "" {
		prefix = string(namespace) + "/"
	}

	// Use first two hex digits as directory, full hex as filename
	return prefix + hexKey[:2] + "/" + hexKey
}

// statAndHeaders retrieves object metadata, checks expiry, and returns parsed headers.
//
// Immutable headers come from the data object's user metadata, overlaid by the companion .meta object (ETag,
// refreshed expiry).
func (s *S3) statAndHeaders(ctx context.Context, key Key) (minio.ObjectInfo, http.Header, s3Meta, error) {
	objectName := s.keyToPath(s.namespace, key)

	objInfo, err := s.client.StatObject(ctx, s.config.Bucket, objectName, minio.StatObjectOptions{})
	if err != nil {
		errResponse := minio.ToErrorResponse(err)
		if errResponse.Code == s3ErrNoSuchKey {
			return minio.ObjectInfo{}, nil, s3Meta{}, os.ErrNotExist
		}
		return minio.ObjectInfo{}, nil, s3Meta{}, errors.Errorf("failed to stat object: %w", err)
	}

	headers := make(http.Header)
	if headersJSON := objInfo.UserMetadata["Headers"]; headersJSON != "" {
		if err := json.Unmarshal([]byte(headersJSON), &headers); err != nil {
			return minio.ObjectInfo{}, nil, s3Meta{}, errors.Errorf("failed to unmarshal headers: %w", err)
		}
	}

	meta, err := s.readMeta(ctx, s.namespace, key)
	if err != nil {
		return minio.ObjectInfo{}, nil, s3Meta{}, err
	}

	// A mismatched companion is an in-flight commit, or a companion lost to a crash or clobbered by another writer.
	//
	// Young objects stay misses so unfinished commits stay unreadable; older ones serve the complete, self-describing
	// data object. Objects whose ETag lived only in the companion stay misses, as serving them lacks a validator.
	if objInfo.UserMetadata[s3TagMetadataKey] != meta.Tag {
		if time.Since(objInfo.LastModified) < s.companionGrace || headers.Get(ETagKey) == "" {
			return minio.ObjectInfo{}, nil, s3Meta{}, os.ErrNotExist
		}
		meta = s3Meta{ExpiresAt: objInfo.Expires, Tag: objInfo.UserMetadata[s3TagMetadataKey]}
	}

	maps.Copy(headers, meta.Headers)

	// Companion expiry takes precedence over the data object's Expires header.
	if meta.ExpiresAt.IsZero() {
		meta.ExpiresAt = objInfo.Expires
	}

	if !meta.ExpiresAt.IsZero() && time.Now().After(meta.ExpiresAt) {
		return minio.ObjectInfo{}, nil, s3Meta{}, errors.Join(os.ErrNotExist, s.Delete(ctx, key))
	}

	if headers.Get("Last-Modified") == "" && !objInfo.LastModified.IsZero() {
		headers.Set("Last-Modified", objInfo.LastModified.UTC().Format(http.TimeFormat))
	}

	return objInfo, headers, meta, nil
}

// Stat returns stored headers plus Content-Length; expired entries are deleted and reported as os.ErrNotExist.
func (s *S3) Stat(ctx context.Context, key Key, opts ...Option) (http.Header, error) {
	objInfo, headers, _, err := s.statAndHeaders(ctx, key)
	if err != nil {
		return nil, err
	}
	headers.Set("Content-Length", strconv.FormatInt(objInfo.Size, 10))
	if h, err := conditionalShortCircuit(headers, opts); err != nil {
		return h, err
	}
	return headers, nil
}

// Open streams the object with parallel range GETs, extending a sliding expiry in the background when due.
func (s *S3) Open(ctx context.Context, key Key, opts ...Option) (io.ReadCloser, http.Header, error) {
	objInfo, headers, meta, err := s.statAndHeaders(ctx, key)
	if err != nil {
		return nil, nil, err
	}

	headers.Set("Content-Length", strconv.FormatInt(objInfo.Size, 10))

	objectName := s.keyToPath(s.namespace, key)

	if newExpiresAt, ok := s.refreshedExpiry(hasSlidingExpiry(objInfo), meta.ExpiresAt, time.Now()); ok {
		// Keep every companion header, not just the ETag, so headers recorded by UpdateMetadata survive the refresh.
		refreshMeta := s3Meta{Headers: meta.Headers.Clone(), ExpiresAt: newExpiresAt, Tag: meta.Tag}
		go func() {
			bgCtx := context.WithoutCancel(ctx)
			if err := s.writeMeta(bgCtx, s.namespace, key, refreshMeta); err != nil {
				s.logger.WarnContext(bgCtx, "Failed to refresh S3 expiration", "key", key, "error", err)
			}
		}()
	}

	if h, err := conditionalShortCircuit(headers, opts); err != nil {
		return nil, h, err
	}

	start, length, partial, rangeErr := rangeShortCircuit(headers, objInfo.Size, opts)
	if rangeErr != nil {
		return nil, headers, rangeErr
	}
	if partial {
		reader, err := s.rangedGetReader(ctx, s.config.Bucket, objectName, start, length, objInfo.ETag)
		if err != nil {
			return nil, nil, err
		}
		return reader, headers, nil
	}

	reader, err := s.parallelGetReader(ctx, s.config.Bucket, objectName, objInfo.Size, objInfo.ETag)
	if err != nil {
		return nil, nil, err
	}

	return reader, headers, nil
}

// refreshedExpiry returns the expiry a read at now extends an entry to, and whether a refresh is due.
//
// Refreshing only below half of MaxTTL avoids rewriting the companion on every read.
func (s *S3) refreshedExpiry(slidingExpiry bool, expiresAt, now time.Time) (time.Time, bool) { //nolint:privatedoc // explains why
	if !slidingExpiry || expiresAt.IsZero() || expiresAt.Sub(now) >= s.config.MaxTTL/2 {
		return time.Time{}, false
	}
	return ceilSecond(now.Add(s.config.MaxTTL)), true
}

func hasSlidingExpiry(objInfo minio.ObjectInfo) bool {
	return objInfo.UserMetadata[s3SlidingExpiryMetadataKey] == "true"
}

func (s *S3) metaPath(namespace Namespace, key Key) string {
	return s.keyToPath(namespace, key) + ".meta"
}

func (s *S3) writeMeta(ctx context.Context, namespace Namespace, key Key, meta s3Meta) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return errors.Wrap(err, "marshal metadata")
	}
	objectName := s.metaPath(namespace, key)
	_, err = s.client.PutObject(ctx, s.config.Bucket, objectName, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{
		ContentType: "application/json",
	})
	if err != nil {
		return errors.Wrap(err, "put metadata object")
	}
	return nil
}

// readMeta reads the companion metadata object for the given key.
//
// Returns a zero s3Meta if the companion does not exist (legacy objects).
func (s *S3) readMeta(ctx context.Context, namespace Namespace, key Key) (s3Meta, error) {
	objectName := s.metaPath(namespace, key)
	obj, err := s.client.GetObject(ctx, s.config.Bucket, objectName, minio.GetObjectOptions{})
	if err != nil {
		return s3Meta{}, errors.Wrap(err, "get metadata object")
	}
	defer obj.Close()

	data, err := io.ReadAll(obj)
	if err != nil {
		if minio.ToErrorResponse(err).Code == s3ErrNoSuchKey {
			return s3Meta{}, nil
		}
		return s3Meta{}, errors.Wrap(err, "read metadata object")
	}

	var meta s3Meta
	if err := json.Unmarshal(data, &meta); err != nil {
		return s3Meta{}, errors.Wrap(err, "unmarshal metadata")
	}
	return meta, nil
}

// ceilSecond rounds a time up to the next whole second.
//
// S3's Expires header has second precision, so a sub-second component would be truncated and
// could cause premature expiry.
func ceilSecond(t time.Time) time.Time { //nolint:privatedoc // explains why
	if t.Nanosecond() == 0 {
		return t
	}
	return t.Truncate(time.Second).Add(time.Second)
}

const s3ErrNoSuchKey = "NoSuchKey"

// s3Reader wraps minio.Object to convert S3 errors to standard errors.
type s3Reader struct {
	obj *minio.Object
}

func (r *s3Reader) Read(p []byte) (int, error) {
	n, err := r.obj.Read(p)
	if err == nil || errors.Is(err, io.EOF) {
		return n, err //nolint:wrapcheck
	}
	// Convert NoSuchKey to os.ErrNotExist for consistency
	errResponse := minio.ToErrorResponse(err)
	if errResponse.Code == s3ErrNoSuchKey {
		return n, os.ErrNotExist
	}
	return n, errors.WithStack(err)
}

func (r *s3Reader) Close() error {
	return errors.WithStack(r.obj.Close())
}

// Create streams the object to S3 in the background; ttl is capped at MaxTTL, and zero gives a sliding expiry.
func (s *S3) Create(ctx context.Context, key Key, headers http.Header, ttl time.Duration, opts ...Option) (Writer, error) {
	slidingExpiry := ttl == 0
	if ttl > s.config.MaxTTL || ttl == 0 {
		ttl = s.config.MaxTTL
	}

	// Clone (to avoid concurrent access) and drop transport headers.
	clonedHeaders := httputil.FilterHeaders(headers, httputil.TransportHeaders...)
	if err := setCreateETag(clonedHeaders, opts...); err != nil {
		return nil, err
	}

	expiresAt := ceilSecond(time.Now().Add(ttl))

	tag, err := newS3Tag()
	if err != nil {
		return nil, err
	}

	userMetadata, err := s3UserMetadata(tag, slidingExpiry, clonedHeaders)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancelCause(ctx)

	pr, pw := io.Pipe()

	writer := &s3Writer{
		s3:        s,
		key:       key,
		namespace: s.namespace,
		pipe:      pw,
		expiresAt: expiresAt,
		headers:   clonedHeaders,
		metadata:  userMetadata,
		tag:       tag,
		ctx:       ctx,
		cancel:    cancel,
		errCh:     make(chan error, 1),
	}

	// Upload in the background through a buffer that decouples the zero-buffer archive pipe from upload chunking.
	//
	// Without it, a blocked uploader (full jobs channel, slow part upload) stalls the archive goroutine. The 8 MiB
	// buffer absorbs archive output during those brief stalls.
	br := bufio.NewReaderSize(pr, 8<<20)
	go writer.upload(pr, br)

	return writer, nil
}

// UpdateMetadata rewrites only the companion object.
//
// The data object's user metadata is immutable without a server-side copy of the body.
func (s *S3) UpdateMetadata(ctx context.Context, key Key, headers http.Header, ttl time.Duration, opts ...Option) error {
	if ttl > s.config.MaxTTL || ttl == 0 {
		ttl = s.config.MaxTTL
	}
	_, stored, meta, err := s.statAndHeaders(ctx, key)
	if err != nil {
		return err
	}
	if _, err := updatedHeaders(stored, headers, opts); err != nil {
		return err
	}
	companion, err := updatedHeaders(meta.Headers, headers, nil)
	if err != nil {
		return err
	}
	companion.Set(ETagKey, stored.Get(ETagKey))
	meta.Headers = companion
	meta.ExpiresAt = ceilSecond(time.Now().Add(ttl))
	return s.writeMeta(ctx, s.namespace, key, meta)
}

// Delete removes the data object and, best-effort, its companion metadata object.
func (s *S3) Delete(ctx context.Context, key Key) error {
	objectName := s.keyToPath(s.namespace, key)
	if err := s.client.RemoveObject(ctx, s.config.Bucket, objectName, minio.RemoveObjectOptions{}); err != nil {
		return errors.Errorf("failed to remove object: %w", err)
	}
	// Best-effort removal of companion metadata object.
	_ = s.client.RemoveObject(ctx, s.config.Bucket, s.metaPath(s.namespace, key), minio.RemoveObjectOptions{}) //nolint:errcheck
	return nil
}

// Invalidate deletes the object; Tiered skips this on its authoritative final tier.
func (s *S3) Invalidate(ctx context.Context, key Key) error {
	return errors.WithStack(s.Delete(ctx, key))
}

// Stats always returns ErrStatsUnavailable, as sizing a bucket would require listing it.
func (s *S3) Stats(_ context.Context) (Stats, error) {
	// S3 can't count or size objects without listing the entire bucket, which is prohibitively slow and expensive.
	return Stats{}, ErrStatsUnavailable
}

type s3Writer struct {
	s3        *S3
	key       Key
	namespace Namespace
	pipe      *io.PipeWriter
	expiresAt time.Time
	headers   http.Header
	metadata  map[string]string
	tag       string
	ctx       context.Context
	cancel    context.CancelCauseFunc
	errCh     chan error
	uploadErr error
	closed    bool
}

func (w *s3Writer) Write(p []byte) (int, error) {
	n, err := w.pipe.Write(p)
	if err != nil {
		// Check if upload failed - if so, return that error instead
		select {
		case uploadErr := <-w.errCh:
			if uploadErr != nil {
				w.uploadErr = uploadErr
				return n, uploadErr
			}
		default:
		}
		return n, errors.WithStack(err)
	}
	return n, nil
}

func (w *s3Writer) Abort(err error) error {
	w.cancel(err)
	return w.Close()
}

func (w *s3Writer) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true

	// Close the pipe writer to signal EOF to the reader
	if err := w.pipe.Close(); err != nil {
		return errors.Wrap(err, "failed to close pipe")
	}

	// If we already captured the upload error during Write, return it
	if w.uploadErr != nil {
		return w.uploadErr
	}

	// Wait for upload to complete and get any error
	if err := <-w.errCh; err != nil {
		return err
	}

	// The write isn't committed until the companion lands, so delete the data object on abort or companion failure.
	//
	// Otherwise the uncommitted write could age past the grace window and become readable. Cleanup failures propagate
	// for the same reason.
	if w.ctx.Err() != nil {
		return w.removeUncommitted()
	}
	metaHeaders := make(http.Header)
	metaHeaders.Set(ETagKey, w.headers.Get(ETagKey))
	if err := w.s3.writeMeta(w.ctx, w.namespace, w.key, s3Meta{Headers: metaHeaders, ExpiresAt: w.expiresAt, Tag: w.tag}); err != nil {
		return errors.Join(err, w.removeUncommitted())
	}
	return nil
}

// removeUncommitted deletes the data object after its upload succeeded but the write failed to commit.
//
// It deletes only while the object still carries this writer's tag, preserving an interleaved
// writer's commit. A failed delete leaves an orphan, as a crash between the two puts would.
func (w *s3Writer) removeUncommitted() error { //nolint:privatedoc // explains why
	ctx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), 30*time.Second)
	defer cancel()
	objectName := w.s3.keyToPath(w.namespace, w.key)
	objInfo, err := w.s3.client.StatObject(ctx, w.s3.config.Bucket, objectName, minio.StatObjectOptions{})
	if err != nil {
		if minio.ToErrorResponse(err).Code == s3ErrNoSuchKey {
			return nil
		}
		return errors.Errorf("failed to stat uncommitted S3 data object %s: %w", objectName, err)
	}
	if objInfo.UserMetadata[s3TagMetadataKey] != w.tag {
		return nil
	}
	if err := w.s3.client.RemoveObject(ctx, w.s3.config.Bucket, objectName, minio.RemoveObjectOptions{}); err != nil {
		return errors.Errorf("failed to remove uncommitted S3 data object %s: %w", objectName, err)
	}
	return nil
}

func (w *s3Writer) upload(pr *io.PipeReader, r io.Reader) {
	var uploadErr error
	defer func() {
		// Use CloseWithError to propagate any error to the writer side
		_ = pr.CloseWithError(uploadErr)
	}()

	objectName := w.s3.keyToPath(w.namespace, w.key)

	// CRC64-NVME is computed while streaming and sent as a trailing header.
	//
	// S3 then validates integrity server-side, rejecting corrupt or truncated uploads.
	opts := minio.PutObjectOptions{
		UserMetadata: w.metadata,
		AutoChecksum: minio.ChecksumCRC64NVME,
		Expires:      w.expiresAt,
		// Without a part size, minio buffers 528MiB for every upload of unknown length, however small the object.
		PartSize: uint64(w.s3.config.UploadPartSizeMB) * 1024 * 1024,
	}

	// Enable concurrent streaming for multi-part uploads if configured
	if w.s3.config.UploadConcurrency > 1 {
		opts.ConcurrentStreamParts = true
		opts.NumThreads = w.s3.config.UploadConcurrency
	}

	// Upload object with streaming (size -1 means unknown size, will use chunked encoding)
	_, err := w.s3.client.PutObject(
		w.ctx,
		w.s3.config.Bucket,
		objectName,
		r,
		-1,
		opts,
	)
	if err != nil {
		uploadErr = errors.Errorf("failed to put object: %w", err)
		w.errCh <- uploadErr
		return
	}

	w.errCh <- nil
}

// Namespace creates a namespaced view of the S3 cache.
func (s *S3) Namespace(namespace Namespace) Cache {
	c := *s
	c.namespace = namespace
	return &c
}

// ListNamespaces returns all unique namespaces in the S3 cache.
//
// Not implemented for S3 - would require listing all objects.
func (s *S3) ListNamespaces(_ context.Context) ([]string, error) {
	return nil, ErrStatsUnavailable
}
