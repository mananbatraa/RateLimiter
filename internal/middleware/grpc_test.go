package middleware

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/mananbatraa/RateLimiter/internal/config"
	"github.com/mananbatraa/RateLimiter/internal/limiter"
	"github.com/mananbatraa/RateLimiter/internal/metrics"
)

// The standard health service stands in for an application: Check is unary
// and Watch is server streaming, so both interceptors are exercised without
// generated code.
const grpcRules = `
rules:
  - name: check
    path_prefix: /grpc.health.v1.Health/Check
    algorithm: sliding_window_log
    limit: 2
    window: 1m
  - name: watch
    path_prefix: /grpc.health.v1.Health/Watch
    limit: 1
    window: 1m
  - name: get-only
    path_prefix: /grpc.health.v1.Health/
    methods: [GET]
    limit: 1
    window: 1m
`

type grpcHarness struct {
	client  healthpb.HealthClient
	metrics *metrics.Metrics
	mr      *miniredis.Miniredis
}

func newGRPCHarness(t *testing.T, rules string, opts Options) *grpcHarness {
	t.Helper()
	rs, err := config.ParseRules([]byte(rules))
	if err != nil {
		t.Fatal(err)
	}
	h := &grpcHarness{metrics: metrics.New(prometheus.NewRegistry())}
	if opts.Limiter == nil {
		h.mr = miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: h.mr.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
		opts.Limiter = limiter.NewRedis(rdb, "t")
	}
	opts.Rules = rs
	opts.Metrics = h.metrics
	if opts.Timeout == 0 {
		opts.Timeout = time.Second
	}

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(
		grpc.UnaryInterceptor(UnaryServerInterceptor(opts)),
		grpc.StreamInterceptor(StreamServerInterceptor(opts)),
	)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	h.client = healthpb.NewHealthClient(conn)
	return h
}

// check calls Health/Check with the given metadata pairs and returns the
// response header metadata alongside the error.
func (h *grpcHarness) check(t *testing.T, kv ...string) (metadata.MD, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, kv...)
	var hdr metadata.MD
	_, err := h.client.Check(ctx, &healthpb.HealthCheckRequest{}, grpc.Header(&hdr))
	return hdr, err
}

func TestGRPCUnaryLimitsWithMetadataAndDetails(t *testing.T) {
	h := newGRPCHarness(t, grpcRules, Options{})
	for i := range 2 {
		hdr, err := h.check(t)
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if got := first(hdr, "ratelimit-limit"); got != "2" {
			t.Fatalf("call %d: ratelimit-limit = %q, want 2", i, got)
		}
		if got, want := first(hdr, "ratelimit-remaining"), []string{"1", "0"}[i]; got != want {
			t.Fatalf("call %d: ratelimit-remaining = %q, want %s", i, got, want)
		}
		if got := first(hdr, "ratelimit-policy"); got != "2;w=60" {
			t.Fatalf("ratelimit-policy = %q", got)
		}
	}

	hdr, err := h.check(t)
	st := status.Convert(err)
	if st.Code() != codes.ResourceExhausted {
		t.Fatalf("third call: %v, want ResourceExhausted", err)
	}
	if first(hdr, "retry-after") != "60" || first(hdr, "ratelimit-remaining") != "0" {
		t.Fatalf("limited metadata = %v", hdr)
	}
	retry, info := details(t, st)
	if d := retry.GetRetryDelay().AsDuration(); d < 59*time.Second || d > time.Minute {
		t.Fatalf("RetryInfo delay = %v, want ~1m", d)
	}
	if info.GetReason() != "RATE_LIMITED" || info.GetDomain() != ErrorDomain || info.GetMetadata()["rule"] != "check" {
		t.Fatalf("ErrorInfo = %v", info)
	}

	if got := testutil.ToFloat64(h.metrics.Decisions.WithLabelValues("check", "sliding_window_log", "allowed")); got != 2 {
		t.Fatalf("allowed metric = %v, want 2", got)
	}
	if got := testutil.ToFloat64(h.metrics.Decisions.WithLabelValues("check", "sliding_window_log", "limited")); got != 1 {
		t.Fatalf("limited metric = %v, want 1", got)
	}
}

func TestGRPCMethodsListTreatsCallsAsPost(t *testing.T) {
	// "get-only" covers the whole service but only for GET, so List (no
	// enforcing rule matches it, and there is no default) is never limited.
	h := newGRPCHarness(t, grpcRules, Options{})
	for range 5 {
		_, err := h.client.List(context.Background(), &healthpb.HealthListRequest{})
		if err != nil {
			t.Fatalf("List was limited: %v", err)
		}
	}
}

func TestGRPCServicePrefixAndDefault(t *testing.T) {
	h := newGRPCHarness(t, `
rules:
  - name: health
    path_prefix: /grpc.health.v1.Health/
    limit: 3
    window: 1m
default:
  limit: 1
  window: 1m
`, Options{})
	// Check and List share the service-wide budget of 3.
	for i := range 3 {
		var err error
		if i%2 == 0 {
			_, err = h.check(t)
		} else {
			_, err = h.client.List(context.Background(), &healthpb.HealthListRequest{})
		}
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if _, err := h.client.List(context.Background(), &healthpb.HealthListRequest{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("fourth call on the service: %v, want ResourceExhausted", err)
	}
}

func TestGRPCHeaderKeyReadsMetadata(t *testing.T) {
	h := newGRPCHarness(t, `
default:
  limit: 1
  window: 1m
  key: header:X-API-Key
`, Options{})
	_, err := h.check(t)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing key: %v, want InvalidArgument", err)
	}
	if _, err := h.check(t, "x-api-key", "k1"); err != nil {
		t.Fatalf("k1 first call: %v", err)
	}
	if _, err := h.check(t, "x-api-key", "k1"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("k1 second call: %v, want ResourceExhausted", err)
	}
	if _, err := h.check(t, "x-api-key", "k2"); err != nil {
		t.Fatalf("k2 has its own budget: %v", err)
	}
}

func TestGRPCTrustProxyUsesForwardedFor(t *testing.T) {
	const rules = "default: {limit: 1, window: 1m}"

	trusted := newGRPCHarness(t, rules, Options{
		TrustProxy:     true, // bufconn has no peer address
		TrustedProxies: []netip.Prefix{netip.MustParsePrefix("192.168.0.0/16")},
	})
	for _, ip := range []string{"10.0.0.1", "10.0.0.2"} {
		if _, err := trusted.check(t, "x-forwarded-for", ip+", 192.168.0.1"); err != nil {
			t.Fatalf("%s: %v", ip, err)
		}
	}
	if _, err := trusted.check(t, "x-forwarded-for", "10.0.0.1"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("10.0.0.1 again: %v, want ResourceExhausted", err)
	}

	// Without TrustProxy the header is ignored: both callers are one peer.
	untrusted := newGRPCHarness(t, rules, Options{})
	if _, err := untrusted.check(t, "x-forwarded-for", "10.0.0.1"); err != nil {
		t.Fatal(err)
	}
	if _, err := untrusted.check(t, "x-forwarded-for", "10.0.0.2"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("spoofed x-forwarded-for: %v, want ResourceExhausted", err)
	}
}

func TestGRPCFailurePolicy(t *testing.T) {
	cases := []struct {
		policy  string
		want    codes.Code
		outcome string
	}{
		{"open", codes.OK, "error_allowed"},
		{"closed", codes.Unavailable, "error_rejected"},
	}
	for _, tc := range cases {
		t.Run(tc.policy, func(t *testing.T) {
			h := newGRPCHarness(t, "failure_policy: "+tc.policy+"\ndefault: {limit: 1, window: 1m}",
				Options{Limiter: failingLimiter{}})
			hdr, err := h.check(t)
			if status.Code(err) != tc.want {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if tc.want == codes.Unavailable {
				if first(hdr, "retry-after") != "1" {
					t.Fatalf("retry-after = %v", hdr)
				}
				_, info := details(t, status.Convert(err))
				if info.GetReason() != "LIMITER_UNAVAILABLE" {
					t.Fatalf("ErrorInfo = %v", info)
				}
			}
			if got := testutil.ToFloat64(h.metrics.Decisions.WithLabelValues("default", "token_bucket", tc.outcome)); got != 1 {
				t.Fatalf("%s metric = %v, want 1", tc.outcome, got)
			}
		})
	}
}

func TestGRPCFailLocalUsesFallback(t *testing.T) {
	h := newGRPCHarness(t, "failure_policy: local\ndefault: {limit: 2, window: 1m}",
		Options{Limiter: failingLimiter{}, Fallback: limiter.NewMemory(nil)})
	for i := range 2 {
		if _, err := h.check(t); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if _, err := h.check(t); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("third call: %v, want ResourceExhausted from the local fallback", err)
	}
	if got := testutil.ToFloat64(h.metrics.Decisions.WithLabelValues("default", "token_bucket", "fallback_limited")); got != 1 {
		t.Fatalf("fallback_limited = %v, want 1", got)
	}
}

func TestGRPCShadowRuleNeverRejects(t *testing.T) {
	h := newGRPCHarness(t, `
failure_policy: closed
rules:
  - name: trial
    path_prefix: /grpc.health.v1.Health/
    shadow: true
    limit: 1
    window: 1m
  - name: check
    path_prefix: /grpc.health.v1.Health/Check
    limit: 10
    window: 1m
`, Options{})
	for i := range 3 {
		hdr, err := h.check(t)
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if first(hdr, "ratelimit-limit") != "10" {
			t.Fatalf("metadata should come from the enforcing rule: %v", hdr)
		}
	}
	if got := testutil.ToFloat64(h.metrics.Decisions.WithLabelValues("trial", "token_bucket", "shadow_limited")); got != 2 {
		t.Fatalf("shadow_limited = %v, want 2", got)
	}
}

func TestGRPCStreamCheckedOnOpen(t *testing.T) {
	h := newGRPCHarness(t, grpcRules, Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := h.client.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("first stream: %v", err)
	}
	hdr, err := stream.Header()
	if err != nil || first(hdr, "ratelimit-remaining") != "0" {
		t.Fatalf("first stream header = %v, %v", hdr, err)
	}
	// The open stream keeps delivering: the limit applies per stream, not
	// per message.

	second, err := h.client.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = second.Recv()
	st := status.Convert(err)
	if st.Code() != codes.ResourceExhausted {
		t.Fatalf("second stream: %v, want ResourceExhausted", err)
	}
	if hdr, _ := second.Header(); first(hdr, "retry-after") != "60" {
		t.Fatalf("second stream header = %v", hdr)
	}
	if retry, _ := details(t, st); retry == nil {
		t.Fatal("missing RetryInfo on a limited stream")
	}
}

func first(md metadata.MD, key string) string {
	if vs := md.Get(key); len(vs) > 0 {
		return vs[0]
	}
	return ""
}

func details(t *testing.T, st *status.Status) (*errdetails.RetryInfo, *errdetails.ErrorInfo) {
	t.Helper()
	var retry *errdetails.RetryInfo
	var info *errdetails.ErrorInfo
	for _, d := range st.Details() {
		switch v := d.(type) {
		case *errdetails.RetryInfo:
			retry = v
		case *errdetails.ErrorInfo:
			info = v
		}
	}
	if retry == nil || info == nil {
		t.Fatalf("status details = %v, want RetryInfo and ErrorInfo", st.Details())
	}
	return retry, info
}

func TestGRPCUnmatchedAndShadowDefaultPassThrough(t *testing.T) {
	unmatched := newGRPCHarness(t, "rules: [{name: other, path_prefix: /other.Service/, limit: 1, window: 1m}]", Options{})
	shadowDefault := newGRPCHarness(t, "default: {shadow: true, limit: 1, window: 1m}", Options{})
	for _, h := range []*grpcHarness{unmatched, shadowDefault} {
		for i := range 3 {
			hdr, err := h.check(t)
			if err != nil || first(hdr, "ratelimit-limit") != "" {
				t.Fatalf("call %d: err %v, metadata %v; want an untouched call", i, err, hdr)
			}
		}
	}
	if got := testutil.ToFloat64(shadowDefault.metrics.Decisions.WithLabelValues("default", "token_bucket", "shadow_limited")); got != 2 {
		t.Fatalf("shadow default shadow_limited = %v, want 2", got)
	}
}
