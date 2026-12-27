package httpserver

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	apiKeyBucketCtxKey ctxKey = "rate_limit_key"

	maxRateLimitBuckets = 10000
	staleBucketTTL      = 10 * time.Minute
)

// apiKeyAuthMiddleware enforces optional API-key authentication when apiKeys is non-empty.
// Accepts credentials via `X-API-Key: <key>` or `Authorization: Bearer <key>`.
// /healthz is always exempt so container/orchestrator probes work without credentials.
func (s *Server) apiKeyAuthMiddleware(next http.Handler) http.Handler {
	if len(s.apiKeys) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}

		token := extractAPIKey(r)
		if token == "" || !s.matchAPIKey(token) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
			return
		}

		// Store a non-reversible truncated hash of the validated key for per-key rate limiting.
		sum := sha256.Sum256([]byte(token))
		bucketKey := "key:" + hex.EncodeToString(sum[:8])
		ctx := context.WithValue(r.Context(), apiKeyBucketCtxKey, bucketKey)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) matchAPIKey(candidate string) bool {
	candBytes := []byte(candidate)
	matched := 0
	for _, valid := range s.apiKeys {
		if subtle.ConstantTimeCompare(candBytes, valid) == 1 {
			matched = 1
		}
	}
	return matched == 1
}

func extractAPIKey(r *http.Request) string {
	if key := strings.TrimSpace(r.Header.Get("X-API-Key")); key != "" {
		return key
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return ""
}

type tokenBucket struct {
	tokens   float64
	lastSeen time.Time
}

type rateLimiter struct {
	mu      sync.Mutex
	rps     float64
	burst   float64
	clock   func() time.Time
	buckets map[string]*tokenBucket
}

func newRateLimiter(rps float64, burst int, clock func() time.Time) *rateLimiter {
	if rps <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = int(math.Ceil(rps))
		if burst < 1 {
			burst = 1
		}
	}
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &rateLimiter{
		rps:     rps,
		burst:   float64(burst),
		clock:   clock,
		buckets: make(map[string]*tokenBucket),
	}
}

// allow consumes 1 token for bucketKey if available; otherwise returns allowed=false and retryAfter seconds.
func (rl *rateLimiter) allow(bucketKey string) (allowed bool, remaining int, retryAfterSec int) {
	now := rl.clock()

	rl.mu.Lock()
	defer rl.mu.Unlock()

	if len(rl.buckets) > maxRateLimitBuckets {
		cutoff := now.Add(-staleBucketTTL)
		for k, b := range rl.buckets {
			if b.lastSeen.Before(cutoff) {
				delete(rl.buckets, k)
			}
		}
	}

	b, ok := rl.buckets[bucketKey]
	if !ok {
		b = &tokenBucket{
			tokens:   rl.burst,
			lastSeen: now,
		}
		rl.buckets[bucketKey] = b
	} else {
		elapsed := now.Sub(b.lastSeen).Seconds()
		if elapsed > 0 {
			b.tokens = math.Min(rl.burst, b.tokens+elapsed*rl.rps)
			b.lastSeen = now
		}
	}

	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		return true, int(math.Floor(b.tokens)), 0
	}

	deficit := 1.0 - b.tokens
	waitSec := int(math.Ceil(deficit / rl.rps))
	if waitSec < 1 {
		waitSec = 1
	}
	return false, 0, waitSec
}

// rateLimitMiddleware enforces per-API-key (when authenticated) or per-client-IP token-bucket
// rate limits. /healthz is exempt. Returns 429 Too Many Requests with Retry-After on limit breach.
func (s *Server) rateLimitMiddleware(next http.Handler) http.Handler {
	if s.limiter == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}

		// Use the validated API-key bucket when API-key auth is enabled; otherwise fall back
		// strictly to client IP so unauthenticated callers cannot spoof headers to bypass limits.
		bucketKey, _ := r.Context().Value(apiKeyBucketCtxKey).(string)
		if bucketKey == "" {
			bucketKey = "ip:" + extractClientIP(r)
		}

		allowed, remaining, retryAfter := s.limiter.allow(bucketKey)
		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(int(s.limiter.burst)))
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
		if !allowed {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
			writeError(w, http.StatusTooManyRequests, "rate_limit_exceeded", "rate limit exceeded; retry later")
			return
		}

		next.ServeHTTP(w, r)
	})
}

func extractClientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first := strings.TrimSpace(strings.Split(xff, ",")[0])
		if first != "" {
			return first
		}
	}
	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		return xri
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	if r.RemoteAddr != "" {
		return r.RemoteAddr
	}
	return "unknown"
}
