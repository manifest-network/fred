package api

import (
	"context"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2/expirable"
	"golang.org/x/time/rate"

	"github.com/manifest-network/fred/internal/metrics"
)

// TrustedProxyConfig holds parsed trusted proxy CIDR ranges.
type TrustedProxyConfig struct {
	prefixes []netip.Prefix
}

// NewTrustedProxyConfig parses CIDR strings into a trusted proxy configuration.
// Invalid CIDR strings are logged and skipped.
func NewTrustedProxyConfig(cidrs []string) *TrustedProxyConfig {
	config := &TrustedProxyConfig{}
	for _, raw := range cidrs {
		entry := strings.TrimSpace(raw)
		if strings.Contains(entry, "/") {
			prefix, err := netip.ParsePrefix(entry)
			if err != nil {
				slog.Warn("invalid trusted proxy CIDR, skipping", "cidr", raw, "error", err)
				continue
			}
			// Mask in the original address family first. Only a prefix wholly
			// contained inside ::ffff:0:0/96 corresponds to an IPv4 network;
			// wider prefixes like ::ffff:192.0.2.1/24 or /64 stay masked IPv6
			// networks instead of widening or becoming invalid IPv4 prefixes.
			prefix = prefix.Masked()
			if prefix.Addr().Is4In6() && prefix.Bits() >= 96 {
				prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96).Masked()
			}
			config.prefixes = append(config.prefixes, prefix)
			continue
		}
		addr, err := netip.ParseAddr(entry)
		if err != nil {
			slog.Warn("invalid trusted proxy CIDR, skipping", "cidr", raw, "error", err)
			continue
		}
		if addr.Zone() != "" {
			slog.Warn("scoped IPv6 trusted proxy not supported, skipping", "cidr", raw)
			continue
		}
		addr = addr.Unmap()
		config.prefixes = append(config.prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return config
}

func (c *TrustedProxyConfig) isTrustedAddr(addr netip.Addr) bool {
	if c == nil || len(c.prefixes) == 0 || !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	addr = addr.Unmap()
	for _, prefix := range c.prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func parseNormalizedAddr(raw string) (netip.Addr, bool) {
	addr, err := netip.ParseAddr(strings.TrimSpace(raw))
	if err != nil || addr.Zone() != "" {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

const (
	// maxVisitors limits the number of tracked IPs to prevent memory exhaustion
	maxVisitors = 10000
	// visitorTTL bounds a visitor entry from insertion; access does not renew it.
	visitorTTL = 3 * time.Minute

	// maxTenants limits the number of tracked tenants to prevent memory exhaustion
	maxTenants = 10000
	// tenantTTL bounds a tenant entry from insertion; access does not renew it.
	tenantTTL = 5 * time.Minute
)

// maxRetryAfterSeconds caps the Retry-After header to prevent overflow when
// converting float64 to int for extremely small rates, and to provide a
// practical upper bound (no client would wait longer than a day).
const maxRetryAfterSeconds = 86400 // 1 day

// calcRetryAfterSeconds calculates the Retry-After header value from a rate limit.
// Returns the per-token refill interval (1/rate), rounded up to at least 1 second,
// capped at maxRetryAfterSeconds. This is a conservative estimate; the actual wait
// time may be shorter if the bucket is partially refilled.
func calcRetryAfterSeconds(r rate.Limit) string {
	rf := float64(r)
	if rf <= 0 || math.IsNaN(rf) || math.IsInf(rf, 0) {
		return "1"
	}
	seconds := math.Ceil(1.0 / rf)
	if seconds > maxRetryAfterSeconds {
		return strconv.Itoa(maxRetryAfterSeconds)
	}
	if seconds < 1 {
		return "1"
	}
	return strconv.Itoa(int(seconds))
}

// limiterCache owns creation and retention together so concurrent first requests
// always consume the same bucket. The expirable LRU bounds both keys and lifetime;
// its individually synchronized Get/Add methods alone cannot make creation atomic.
type limiterCache struct {
	mu      sync.Mutex
	entries *lru.LRU[string, *rate.Limiter]
	rate    rate.Limit
	burst   int
}

func newLimiterCache(size int, ttl time.Duration, rps float64, burst int) *limiterCache {
	return &limiterCache{entries: lru.NewLRU[string, *rate.Limiter](size, nil, ttl), rate: rate.Limit(rps), burst: burst}
}

func (c *limiterCache) get(key string) *rate.Limiter {
	c.mu.Lock()
	defer c.mu.Unlock()
	if limiter, ok := c.entries.Get(key); ok {
		return limiter
	}
	limiter := rate.NewLimiter(c.rate, c.burst)
	c.entries.Add(key, limiter)
	return limiter
}

// RateLimiter implements per-IP rate limiting using a token bucket algorithm.
type RateLimiter struct {
	visitors       *limiterCache
	trustedProxies *TrustedProxyConfig
}

// NewRateLimiter creates a new rate limiter.
// rps is requests per second, burst is the maximum burst size.
// trustedProxies is optional - if nil or empty, X-Forwarded-For headers are ignored.
func NewRateLimiter(rps float64, burst int, trustedProxies *TrustedProxyConfig) *RateLimiter {
	// expirable.LRU handles both LRU eviction (when maxVisitors reached)
	// and TTL-based expiration (cleanup of stale entries)
	cache := newLimiterCache(maxVisitors, visitorTTL, rps, burst)

	return &RateLimiter{
		visitors:       cache,
		trustedProxies: trustedProxies,
	}
}

// getVisitor retrieves or creates a rate limiter for the given IP.
func (rl *RateLimiter) getVisitor(ip string) *rate.Limiter {
	return rl.visitors.get(ip)
}

// retryAfterSeconds returns the Retry-After header value in seconds.
// This is the per-token refill interval, a conservative estimate of when
// the client may retry.
func (rl *RateLimiter) retryAfterSeconds() string {
	return calcRetryAfterSeconds(rl.visitors.rate)
}

// Middleware returns an HTTP middleware that enforces rate limiting.
func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := rl.getClientIP(r)

		limiter := rl.getVisitor(ip)
		if !limiter.Allow() {
			slog.Warn("rate limit exceeded", "ip", ip, "path", loggedPath(r))
			metrics.RateLimitRejections.Global.Inc()
			w.Header().Set("Retry-After", rl.retryAfterSeconds())
			writeError(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// getClientIP extracts the client IP from the request.
// It only trusts X-Forwarded-For and X-Real-IP headers if the request
// comes from a configured trusted proxy. This prevents IP spoofing attacks
// where malicious clients set these headers to bypass rate limiting.
//
// For X-Forwarded-For, it uses rightmost-trusted extraction: walking from
// right to left, skipping trusted proxy IPs, and returning the first
// non-trusted IP. This prevents spoofing in multi-proxy chains where an
// attacker can prepend arbitrary IPs to the header.
func (rl *RateLimiter) getClientIP(r *http.Request) string {
	// Parse and canonicalize the direct peer address once at the boundary.
	directAddr, directOK := extractDirectAddr(r.RemoteAddr)
	directIP := extractDirectIP(r.RemoteAddr)
	if directOK {
		directIP = directAddr.String()
	}

	// Only trust forwarded headers if the direct connection is from a trusted proxy.
	if directOK && rl.trustedProxies != nil && rl.trustedProxies.isTrustedAddr(directAddr) {
		// Check all X-Forwarded-For header lines (RFC 9110 §5.3: multiple lines are
		// equivalent to comma-joining them in order). Walking from the last header
		// and rightmost comma-separated entry ensures a proxy appending a new
		// header line cannot be defeated by a spoofed earlier header line.
		if xffValues := r.Header.Values("X-Forwarded-For"); len(xffValues) > 0 {
			for h := len(xffValues) - 1; h >= 0; h-- {
				parts := strings.Split(xffValues[h], ",")
				for i := len(parts) - 1; i >= 0; i-- {
					addr, ok := parseNormalizedAddr(parts[i])
					if !ok {
						// Fail closed on the first unparsable hop so a malformed
						// proxy entry cannot step left into client-supplied values.
						return directIP
					}
					if !rl.trustedProxies.isTrustedAddr(addr) {
						return addr.String()
					}
				}
			}
			// Do not fall through to X-Real-IP when X-Forwarded-For was present:
			// otherwise an attacker behind a proxy that only sets XFF could spoof
			// X-Forwarded-For: <trusted-proxy> + X-Real-IP: <spoofed-ip>.
			return directIP
		}

		// Check X-Real-IP header only when X-Forwarded-For is absent
		if xri := r.Header.Get("X-Real-IP"); xri != "" {
			if addr, ok := parseNormalizedAddr(xri); ok {
				return addr.String()
			}
			// Invalid IP in header, fall through to RemoteAddr
		}
	}

	return directIP
}

func extractDirectAddr(remoteAddr string) (netip.Addr, bool) {
	// Preserve any IPv6 zone on the direct peer address so scoped link-local
	// peers cannot match an unscoped trusted-proxy entry across interfaces.
	if ap, err := netip.ParseAddrPort(strings.TrimSpace(remoteAddr)); err == nil {
		return ap.Addr().Unmap(), true
	}
	addr, err := netip.ParseAddr(strings.TrimSpace(extractDirectIP(remoteAddr)))
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

// extractDirectIP extracts the IP address from RemoteAddr (host:port format).
func extractDirectIP(remoteAddr string) string {
	ip, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return remoteAddr
	}
	return ip
}

// TenantRateLimiter implements per-tenant rate limiting using a token bucket algorithm.
// This is used for authenticated endpoints where the tenant identity is known.
// Tokens are cryptographically validated before consuming from the bucket to prevent
// attackers from burning a victim's quota with forged tokens.
type TenantRateLimiter struct {
	tenants      *limiterCache
	bech32Prefix string
}

// NewTenantRateLimiter creates a new per-tenant rate limiter.
// rps is requests per second, burst is the maximum burst size per tenant.
// bech32Prefix is used for cryptographic token validation before bucket consumption.
func NewTenantRateLimiter(rps float64, burst int, bech32Prefix string) *TenantRateLimiter {
	cache := newLimiterCache(maxTenants, tenantTTL, rps, burst)

	return &TenantRateLimiter{
		tenants:      cache,
		bech32Prefix: bech32Prefix,
	}
}

// getLimiter retrieves or creates a rate limiter for the given tenant.
func (tl *TenantRateLimiter) getLimiter(tenant string) *rate.Limiter {
	return tl.tenants.get(tenant)
}

// Allow checks if a request from the tenant is allowed.
func (tl *TenantRateLimiter) Allow(tenant string) bool {
	return tl.getLimiter(tenant).Allow()
}

// retryAfterSeconds returns the Retry-After header value in seconds.
// This is the per-token refill interval, a conservative estimate of when
// the client may retry.
func (tl *TenantRateLimiter) retryAfterSeconds() string {
	return calcRetryAfterSeconds(tl.tenants.rate)
}

// authTokenKey is the context key for storing a validated *AuthToken.
type authTokenKey struct{}

// payloadAuthTokenKey is the context key for storing a validated *PayloadAuthToken.
type payloadAuthTokenKey struct{}

// AuthTokenFromContext retrieves the pre-validated AuthToken from request context.
// Returns nil when called outside the authenticated router middleware.
func AuthTokenFromContext(ctx context.Context) *AuthToken {
	token, _ := ctx.Value(authTokenKey{}).(*AuthToken)
	return token
}

// PayloadAuthTokenFromContext retrieves the pre-validated PayloadAuthToken from request context.
// Returns nil if no token was stored (e.g. rate limiting disabled).
func PayloadAuthTokenFromContext(ctx context.Context) *PayloadAuthToken {
	token, _ := ctx.Value(payloadAuthTokenKey{}).(*PayloadAuthToken)
	return token
}

// AuthMiddleware returns middleware that validates AuthTokens and applies per-tenant
// rate limiting. Tokens are cryptographically validated BEFORE consuming from the
// bucket, preventing attackers from burning a victim's quota with forged tokens.
// The validated token is stored in request context so handlers skip re-validation.
func (tl *TenantRateLimiter) AuthMiddleware() func(http.Handler) http.Handler {
	return authTokenMiddleware(tl.bech32Prefix, tl)
}

// authTokenMiddleware authenticates before downstream admission even when tenant
// rate limiting is disabled. Only this boundary attaches a validated token; the
// optional limiter consumes its quota after validation and before dispatch.
func authTokenMiddleware(bech32Prefix string, limiter *TenantRateLimiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tokenStr, err := extractBearerToken(r)
			if err != nil {
				writeError(w, errMsgUnauthorized, http.StatusUnauthorized)
				return
			}

			token, err := ParseAuthToken(tokenStr)
			if err != nil {
				writeError(w, errMsgUnauthorized, http.StatusUnauthorized)
				return
			}

			if err := token.Validate(bech32Prefix); err != nil {
				writeError(w, errMsgUnauthorized, http.StatusUnauthorized)
				return
			}

			if limiter != nil && !limiter.Allow(token.Tenant) {
				slog.Warn("tenant rate limit exceeded",
					"tenant", token.Tenant,
					"path", loggedPath(r),
				)
				metrics.RateLimitRejections.Tenant.Inc()
				w.Header().Set("Retry-After", limiter.retryAfterSeconds())
				writeError(w, "rate limit exceeded", http.StatusTooManyRequests)
				return
			}

			ctx := context.WithValue(r.Context(), authTokenKey{}, token)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// PayloadAuthMiddleware returns middleware that validates PayloadAuthTokens and applies
// per-tenant rate limiting. Same validate-before-consume pattern as AuthMiddleware.
// Increments PayloadUploadsTotal{invalid_auth} on rejection so the metric fires
// regardless of whether rate limiting is enabled (the handler fallback path also
// increments on its own rejections).
func (tl *TenantRateLimiter) PayloadAuthMiddleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tokenStr, err := extractBearerToken(r)
			if err != nil {
				metrics.PayloadUploads.InvalidAuth.Inc()
				writeError(w, errMsgUnauthorized, http.StatusUnauthorized)
				return
			}

			token, err := ParsePayloadAuthToken(tokenStr)
			if err != nil {
				metrics.PayloadUploads.InvalidAuth.Inc()
				writeError(w, errMsgUnauthorized, http.StatusUnauthorized)
				return
			}

			if err := token.Validate(tl.bech32Prefix); err != nil {
				metrics.PayloadUploads.InvalidAuth.Inc()
				writeError(w, errMsgUnauthorized, http.StatusUnauthorized)
				return
			}

			if !tl.Allow(token.Tenant) {
				slog.Warn("tenant rate limit exceeded",
					"tenant", token.Tenant,
					"path", loggedPath(r),
				)
				metrics.RateLimitRejections.Tenant.Inc()
				w.Header().Set("Retry-After", tl.retryAfterSeconds())
				writeError(w, "rate limit exceeded", http.StatusTooManyRequests)
				return
			}

			ctx := context.WithValue(r.Context(), payloadAuthTokenKey{}, token)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}
