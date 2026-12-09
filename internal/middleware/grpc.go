package middleware

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/mananbatraa/RateLimiter/internal/config"
	"github.com/mananbatraa/RateLimiter/internal/limiter"
)

// ErrorDomain is the ErrorInfo domain attached to rate limiting statuses.
const ErrorDomain = "ratelimiter"

// UnaryServerInterceptor enforces opts.Rules on unary gRPC calls with the
// same rules, limiters, failure policy, shadow rules and metrics as the HTTP
// middleware. A rule's path_prefix is matched against the full method name
// ("/pkg.Service/Method", so "/pkg.Service/" covers a whole service), every
// call counts as a POST for a rule's methods list, and header:<Name> keys read
// request metadata. TrustProxy uses the first x-forwarded-for address.
//
// A limited call fails with codes.ResourceExhausted carrying RetryInfo and
// ErrorInfo details; under failure_policy "closed" a limiter outage fails
// with codes.Unavailable. RateLimit-* and Retry-After values are sent as
// lowercase response header metadata.
func UnaryServerInterceptor(opts Options) grpc.UnaryServerInterceptor {
	opts = opts.withDefaults()
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := opts.checkRPC(ctx, info.FullMethod, func(md metadata.MD) { _ = grpc.SetHeader(ctx, md) }); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// StreamServerInterceptor is UnaryServerInterceptor for streaming calls. A
// stream is checked once, when it opens, and costs the rule's cost once.
func StreamServerInterceptor(opts Options) grpc.StreamServerInterceptor {
	opts = opts.withDefaults()
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := opts.checkRPC(ss.Context(), info.FullMethod, func(md metadata.MD) { _ = ss.SetHeader(md) }); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func (opts Options) withDefaults() Options {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return opts
}

// checkRPC decides one call. It returns a gRPC status error when the call
// must not reach the handler, and passes rate limit metadata to setHeader.
func (opts Options) checkRPC(ctx context.Context, fullMethod string, setHeader func(metadata.MD)) error {
	r := rpcRequest(ctx, fullMethod)
	rules := opts.Rules.Current()
	for _, sr := range rules.ShadowMatches(r) {
		opts.shadow(r, rules, sr)
	}

	rule := rules.Match(r)
	if rule == nil {
		return nil
	}
	if rule.Shadow {
		opts.shadow(r, rules, rule)
		return nil
	}
	clientKey, ok := ClientKey(r, rule.Key, opts.TrustProxy)
	if !ok {
		name := strings.ToLower(strings.TrimPrefix(rule.Key, "header:"))
		return status.Error(codes.InvalidArgument, "request is missing the "+name+" metadata")
	}

	d := opts.decide(ctx, rules, rule, clientKey)
	switch {
	case d.exempt:
		record(opts.Metrics, rule, d.tier, "exempt")
		return nil
	case d.err != nil && rules.FailurePolicy == config.FailClosed:
		record(opts.Metrics, rule, d.tier, "error_rejected")
		setHeader(metadata.Pairs("retry-after", "1"))
		return withDetails(status.New(codes.Unavailable, "rate limiter is unavailable, try again shortly"),
			time.Second, "LIMITER_UNAVAILABLE", rule.Name)
	case d.err != nil:
		record(opts.Metrics, rule, d.tier, "error_allowed")
		return nil
	case !d.res.Allowed:
		md := rateLimitMD(d.res, d.rule)
		md.Set("retry-after", strconv.FormatInt(ceilSeconds(d.res.RetryAfter), 10))
		setHeader(md)
		record(opts.Metrics, rule, d.tier, d.prefix+"limited")
		return withDetails(status.New(codes.ResourceExhausted, "too many requests"),
			d.res.RetryAfter, "RATE_LIMITED", rule.Name)
	default:
		setHeader(rateLimitMD(d.res, d.rule))
		record(opts.Metrics, rule, d.tier, d.prefix+"allowed")
		return nil
	}
}

// rpcRequest describes a gRPC call as the HTTP request the rules and key
// extraction understand: gRPC is POST over HTTP/2 to "/pkg.Service/Method",
// and metadata keys are header names.
func rpcRequest(ctx context.Context, fullMethod string) *http.Request {
	h := http.Header{}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		for k, vs := range md {
			for _, v := range vs {
				h.Add(k, v)
			}
		}
	}
	r := (&http.Request{Method: http.MethodPost, URL: &url.URL{Path: fullMethod}, Header: h}).WithContext(ctx)
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		r.RemoteAddr = p.Addr.String()
	}
	return r
}

func rateLimitMD(res limiter.Result, rule limiter.Rule) metadata.MD {
	h := http.Header{}
	setHeaders(h, res, rule)
	md := metadata.MD{}
	for k, vs := range h {
		md.Set(strings.ToLower(k), vs...)
	}
	return md
}

func withDetails(st *status.Status, retry time.Duration, reason, rule string) error {
	ds, err := st.WithDetails(
		&errdetails.RetryInfo{RetryDelay: durationpb.New(retry)},
		&errdetails.ErrorInfo{Reason: reason, Domain: ErrorDomain, Metadata: map[string]string{"rule": rule}},
	)
	if err != nil {
		return st.Err()
	}
	return ds.Err()
}
