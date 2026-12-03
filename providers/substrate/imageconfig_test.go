package substrate

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// insecureRewrite points a registry host at an httptest server (plain HTTP).
func insecureRewrite(from, tsURL string) map[string]registryEndpoint {
	return map[string]registryEndpoint{from: {host: strings.TrimPrefix(tsURL, "http://"), insecure: true}}
}

func testRegistryResolver(t *testing.T, rewrites map[string]registryEndpoint) *registryResolver {
	t.Helper()
	r, err := newRegistryResolver(rewrites)
	if err != nil {
		t.Fatalf("newRegistryResolver: %v", err)
	}
	return r
}

type registryRoundTripFunc func(*http.Request) (*http.Response, error)

func (f registryRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// TestRegistryResolverEntrypoint: a single-arch image resolves to Entrypoint ++ Cmd.
func TestRegistryResolverEntrypoint(t *testing.T) {
	const digest = "sha256:aaa"
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/gofer-runtime/manifests/"+digest, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{"digest": "sha256:cfg"}})
	})
	mux.HandleFunc("/v2/gofer-runtime/blobs/sha256:cfg", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{
			"Entrypoint": []string{"/runtime"}, "Cmd": []string{"--serve"},
		}})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	r := testRegistryResolver(t, insecureRewrite("localhost:5001", ts.URL))
	cmd, err := r.resolve(context.Background(), "localhost:5001/gofer-runtime@"+digest)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if len(cmd) != 2 || cmd[0] != "/runtime" || cmd[1] != "--serve" {
		t.Errorf("cmd = %v, want [/runtime --serve]", cmd)
	}
}

// TestRegistryResolverTokenChallenge: the resolver answers a Bearer-token challenge
// (an anonymous pull from a public-style registry) and retries with the token.
func TestRegistryResolverTokenChallenge(t *testing.T) {
	const digest = "sha256:bbb"
	var baseURL string
	authed := false
	mux := http.NewServeMux()
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("scope") == "" {
			t.Errorf("token request missing scope")
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"token": "tok"})
	})
	mux.HandleFunc("/v2/o/r/manifests/"+digest, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="`+baseURL+`/token",service="reg",scope="repository:o/r:pull"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		authed = true
		_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{"digest": "sha256:c"}})
	})
	mux.HandleFunc("/v2/o/r/blobs/sha256:c", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{"Entrypoint": []string{"/x"}}})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()
	baseURL = ts.URL

	r := testRegistryResolver(t, insecureRewrite("reg.example", ts.URL))
	cmd, err := r.resolve(context.Background(), "reg.example/o/r@"+digest)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if !authed || len(cmd) != 1 || cmd[0] != "/x" {
		t.Errorf("cmd = %v authed = %v, want [/x] authed", cmd, authed)
	}
}

func TestRegistryResolverBlocksInternalDestinations(t *testing.T) {
	var reached atomic.Int32
	internal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]string{"token": "unexpected"})
	}))
	defer internal.Close()

	for _, tc := range []struct{ name, realm string }{
		{"loopback realm", internal.URL + "/token"},
		{"metadata realm", "http://169.254.169.254/latest/meta-data"},
		{"private-network realm", "https://10.0.0.1/token"},
		{"DNS-resolved loopback realm", "https://localhost:443/token"},
		{"non-HTTP realm", "file:///etc/passwd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="`+tc.realm+`"`)
				w.WriteHeader(http.StatusUnauthorized)
			}))
			defer registry.Close()
			r := testRegistryResolver(t, insecureRewrite("reg.example", registry.URL))
			if _, err := r.resolve(context.Background(), "reg.example/app@sha256:abc"); err == nil {
				t.Fatal("untrusted realm was accepted")
			}
			if reached.Load() != 0 {
				t.Fatal("internal realm received a request")
			}
		})
	}

	// The app's image registry is untrusted too, before any auth challenge.
	host := strings.TrimPrefix(internal.URL, "http://")
	r := testRegistryResolver(t, nil)
	if _, err := r.resolve(context.Background(), host+"/app@sha256:abc"); err == nil {
		t.Fatal("unconfigured loopback image registry was accepted")
	}
	if reached.Load() != 0 {
		t.Fatal("unconfigured loopback registry received a request")
	}
	if _, err := r.dialContext(context.Background(), "tcp", "localhost:80"); err == nil || !strings.Contains(err.Error(), "non-public") {
		t.Fatalf("DNS-resolved loopback was not blocked before dial: %v", err)
	}
}

func TestRegistryResolverBlocksRedirectsToInternalDestinations(t *testing.T) {
	var reached atomic.Int32
	internal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer internal.Close()

	for _, tc := range []struct {
		name      string
		challenge bool
	}{
		{"manifest redirect", false},
		{"token-realm redirect", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var baseURL string
			registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.challenge && r.URL.Path != "/token" {
					w.Header().Set("WWW-Authenticate", `Bearer realm="`+baseURL+`/token"`)
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				http.Redirect(w, r, internal.URL+"/token", http.StatusFound)
			}))
			defer registry.Close()
			baseURL = registry.URL
			r := testRegistryResolver(t, insecureRewrite("reg.example", registry.URL))
			if _, err := r.resolve(context.Background(), "reg.example/app@sha256:abc"); err == nil {
				t.Fatal("redirect to an internal destination was accepted")
			}
			if reached.Load() != 0 {
				t.Fatal("internal redirect target received a request")
			}
		})
	}
}

func TestRegistryResolverRejectsAnotherTrustedInternalOrigin(t *testing.T) {
	var reached atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]string{"token": "unexpected"})
	}))
	defer other.Close()
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="`+other.URL+`/token"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer registry.Close()
	rewrites := insecureRewrite("reg.example", registry.URL)
	rewrites["other.example"] = registryEndpoint{host: strings.TrimPrefix(other.URL, "http://"), insecure: true}
	r := testRegistryResolver(t, rewrites)
	if _, err := r.resolve(context.Background(), "reg.example/app@sha256:abc"); err == nil {
		t.Fatal("a registry selected another administrator-rewritten internal origin")
	}
	if reached.Load() != 0 {
		t.Fatal("other internal registry received a token-realm request")
	}
	previous, _ := http.NewRequest(http.MethodGet, registry.URL+"/v2/app", nil)
	next, _ := http.NewRequest(http.MethodGet, other.URL+"/token", nil)
	if err := r.checkRedirect(next, []*http.Request{previous}); err == nil {
		t.Fatal("redirect to another administrator-rewritten internal origin was accepted")
	}
}

func TestRegistryResolverRejectsReturnToInternalOrigin(t *testing.T) {
	r := testRegistryResolver(t, insecureRewrite("reg.example", "http://127.0.0.1:5000"))
	first, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:5000/v2/app", nil)
	public, _ := http.NewRequest(http.MethodGet, "https://public.example/blob", nil)
	same, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:5000/v2/next", nil)
	if err := r.checkRedirect(same, []*http.Request{first}); err != nil {
		t.Fatalf("same-origin redirect was rejected: %v", err)
	}
	if err := r.checkRedirect(same, []*http.Request{first, public}); err == nil {
		t.Fatal("public origin was allowed to redirect back to an internal origin")
	}
}

func TestRegistryResolverRejectsInternalChallengeAfterRedirect(t *testing.T) {
	var tokenRequests atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/token" {
			tokenRequests.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]string{"token": "unexpected"})
			return
		}
		http.Redirect(w, req, "https://public.example/manifest", http.StatusFound)
	}))
	defer registry.Close()
	r := testRegistryResolver(t, insecureRewrite("reg.example", registry.URL))
	upstream := r.hc.Transport
	r.hc.Transport = registryRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "public.example" {
			return upstream.RoundTrip(req)
		}
		header := http.Header{}
		header.Set("WWW-Authenticate", `Bearer realm="`+registry.URL+`/token"`)
		return &http.Response{
			StatusCode: http.StatusUnauthorized, Header: header,
			Body: io.NopCloser(strings.NewReader("")), Request: req,
		}, nil
	})
	if _, err := r.resolve(context.Background(), "reg.example/app@sha256:abc"); err == nil {
		t.Fatal("public registry challenge for an internal token realm was accepted")
	}
	if tokenRequests.Load() != 0 {
		t.Fatal("public registry caused a request to the internal token endpoint")
	}
}

func TestPublicRegistryIP(t *testing.T) {
	for _, tc := range []struct {
		address string
		public  bool
	}{
		{"0.1.2.3", false},
		{"10.0.0.1", false},
		{"100.64.0.1", false},
		{"192.0.2.1", false},
		{"198.18.0.1", false},
		{"::ffff:10.0.0.1", false},
		{"64:ff9b::a9fe:a9fe", false},
		{"64:ff9b:1::a9fe:a9fe", false},
		{"2001:db8::1", false},
		{"2002:0a00:0001::1", false},
		{"8.8.8.8", true},
		{"2606:4700:4700::1111", true},
	} {
		t.Run(tc.address, func(t *testing.T) {
			if got := publicRegistryIP(netip.MustParseAddr(tc.address)); got != tc.public {
				t.Errorf("publicRegistryIP(%s) = %t, want %t", tc.address, got, tc.public)
			}
		})
	}
}

func TestRegistryDialFallsBackWithinDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	parentDeadline, _ := ctx.Deadline()
	addrs := []net.IPAddr{{IP: net.ParseIP("8.8.8.8")}, {IP: net.ParseIP("1.1.1.1")}}
	var attempts int
	conn, err := dialRegistryAddresses(ctx, "tcp", "registry.example", "443", addrs, func(attemptCtx context.Context, _, _ string) (net.Conn, error) {
		attempts++
		deadline, ok := attemptCtx.Deadline()
		if !ok || (attempts == 1 && !deadline.Before(parentDeadline)) {
			t.Fatal("dial attempt was not bounded to leave time for another address")
		}
		if attempts == 1 {
			<-attemptCtx.Done()
			return nil, attemptCtx.Err()
		}
		if attemptCtx.Err() != nil {
			t.Fatal("second dial attempt has no remaining time")
		}
		client, server := net.Pipe()
		t.Cleanup(func() { _ = server.Close() })
		return client, nil
	})
	if err != nil {
		t.Fatalf("fallback dial: %v", err)
	}
	defer conn.Close()
	if attempts != 2 {
		t.Fatalf("dial attempts = %d, want 2", attempts)
	}
}

func TestRegistryResolverRejectsOtherSchemeOnTrustedAddress(t *testing.T) {
	for _, tc := range []struct {
		name, rewrite, target string
		insecure              bool
	}{
		{"HTTP rewrite to HTTPS", "127.0.0.1:5000", "https://127.0.0.1:5000/token", true},
		{"HTTPS rewrite to HTTP", "127.0.0.1:5000", "http://127.0.0.1:5000/token", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := testRegistryResolver(t, map[string]registryEndpoint{"reg.example": {host: tc.rewrite, insecure: tc.insecure}})
			u, _ := url.Parse(tc.target)
			if err := r.validateDestination(u); err == nil {
				t.Fatal("unapproved scheme on the trusted address was allowed")
			}
		})
	}
}

func TestRegistryResolverRejectsUserinfo(t *testing.T) {
	r := testRegistryResolver(t, nil)
	u, _ := url.Parse("https://user:password@registry.example/v2/app")
	if err := r.validateDestination(u); err == nil {
		t.Fatal("registry URL with userinfo was accepted")
	}
}

func TestRegistryResolverRejectsIDNInternalAlias(t *testing.T) {
	r := testRegistryResolver(t, map[string]registryEndpoint{
		"reg.example": {host: "localhost:5000", insecure: true},
	})

	transport := r.hc.Transport.(*http.Transport)
	var dialed string
	transport.DialContext = func(_ context.Context, _, address string) (net.Conn, error) {
		dialed = address
		return nil, context.Canceled
	}
	s := &regSession{r: r, host: "localhost:5000", scheme: "http", repo: "app"}
	_, err := s.do(context.Background(), "https://ｌｏｃａｌｈｏｓｔ:5000/token", "application/json", false)
	if err == nil || !strings.Contains(err.Error(), "non-ASCII") {
		t.Errorf("IDN alias was not rejected: %v", err)
	}
	if dialed != "" {
		t.Errorf("IDN alias reached the HTTP transport dial for %q", dialed)
	}
}

func TestRegistryRedirectLimit(t *testing.T) {
	r := testRegistryResolver(t, nil)
	previous, _ := http.NewRequest(http.MethodGet, "https://registry.example/v2/app", nil)
	for _, tc := range []struct {
		name    string
		count   int
		allowed bool
	}{
		{"ninth redirect", 9, true},
		{"tenth redirect", 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			via := make([]*http.Request, tc.count)
			for i := range via {
				via[i] = previous
			}
			next, _ := http.NewRequest(http.MethodGet, "https://registry.example/v2/next", nil)
			if err := r.checkRedirect(next, via); (err == nil) != tc.allowed {
				t.Errorf("redirect with %d previous requests: %v", tc.count, err)
			}
		})
	}
}

func TestRegistryRedirectDoesNotForwardBearerToAnotherHost(t *testing.T) {
	r := testRegistryResolver(t, nil)
	previous, _ := http.NewRequest(http.MethodGet, "https://registry.example/v2/app", nil)
	next, _ := http.NewRequest(http.MethodGet, "https://cdn.example/blob", nil)
	next.Header.Set("Authorization", "Bearer registry-token")
	if err := r.checkRedirect(next, []*http.Request{previous}); err != nil {
		t.Fatal(err)
	}
	if next.Header.Get("Authorization") != "" {
		t.Fatal("registry bearer was forwarded to a different host")
	}
}

// TestRegistryResolverIndex: a multi-arch index resolves down to this platform's
// manifest before reading the config.
func TestRegistryResolverIndex(t *testing.T) {
	const digest = "sha256:idx"
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/app/manifests/"+digest, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"manifests": []map[string]any{
			{"digest": "sha256:other", "platform": map[string]string{"os": "linux", "architecture": "mips"}},
			{"digest": "sha256:mine", "platform": map[string]string{"os": "linux", "architecture": runtime.GOARCH}},
		}})
	})
	mux.HandleFunc("/v2/app/manifests/sha256:mine", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{"digest": "sha256:c"}})
	})
	mux.HandleFunc("/v2/app/blobs/sha256:c", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{"Entrypoint": []string{"/app"}}})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	r := testRegistryResolver(t, insecureRewrite("reg.io", ts.URL))
	cmd, err := r.resolve(context.Background(), "reg.io/app@"+digest)
	if err != nil || len(cmd) != 1 || cmd[0] != "/app" {
		t.Errorf("cmd = %v, err = %v, want [/app]", cmd, err)
	}
}

// TestRegistryResolverNoEntrypoint: an image that declares neither Entrypoint nor Cmd
// is an error (a durable actor needs a process command).
func TestRegistryResolverNoEntrypoint(t *testing.T) {
	const digest = "sha256:ccc"
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/bare/manifests/"+digest, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{"digest": "sha256:c"}})
	})
	mux.HandleFunc("/v2/bare/blobs/sha256:c", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{}})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	r := testRegistryResolver(t, insecureRewrite("reg.io", ts.URL))
	if _, err := r.resolve(context.Background(), "reg.io/bare@"+digest); err == nil {
		t.Fatal("want an error for an image with no entrypoint or cmd, got nil")
	}
}

// TestParseImageRef covers registry detection (explicit host vs Docker Hub short ref).
func TestParseImageRef(t *testing.T) {
	cases := []struct{ ref, reg, repo, id string }{
		{"localhost:5001/gofer@sha256:abc", "localhost:5001", "gofer", "sha256:abc"},
		{"ghcr.io/acme/gofer-runtime@sha256:d", "ghcr.io", "acme/gofer-runtime", "sha256:d"},
		{"nginx@sha256:x", "registry-1.docker.io", "library/nginx", "sha256:x"},
		{"reg.io/team/app/sub@sha256:y", "reg.io", "team/app/sub", "sha256:y"},
		{"reg.io/team/app:v1.2", "reg.io", "team/app", "v1.2"},
		{"reg.io/a__b/app@sha256:abc", "reg.io", "a__b/app", "sha256:abc"},
	}
	for _, c := range cases {
		reg, repo, id, err := parseImageRef(c.ref)
		if err != nil || reg != c.reg || repo != c.repo || id != c.id {
			t.Errorf("parseImageRef(%q) = (%q,%q,%q,%v), want (%q,%q,%q)", c.ref, reg, repo, id, err, c.reg, c.repo, c.id)
		}
	}
}

func TestRegistryResolverRejectsMalformedImageRefs(t *testing.T) {
	var requests atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer registry.Close()
	r := testRegistryResolver(t, insecureRewrite("reg.example", registry.URL))
	for _, ref := range []string{
		"reg.example/app/../admin@sha256:abc",
		"reg.example/app?path=/admin@sha256:abc",
		"reg.example/app#fragment@sha256:abc",
		"reg.example?query=1/app@sha256:abc",
		"reg.example/app:../admin",
		"reg.example/app:tag%2fadmin",
		"reg.example/app@sha256:abc?admin",
		"reg.example/app@sha256:abc/../../admin",
		"reg.example/app@sha256:..",
	} {
		t.Run(ref, func(t *testing.T) {
			if _, err := r.resolve(context.Background(), ref); err == nil {
				t.Fatal("malformed image ref was accepted")
			}
			if requests.Load() != 0 {
				t.Fatal("malformed image ref reached the registry")
			}
		})
	}
}

func TestRegistryResolverRejectsMalformedDescriptorDigests(t *testing.T) {
	for _, tc := range []struct {
		name, document string
	}{
		{"index manifest", `{"manifests":[{"digest":"sha256:../../admin","platform":{"os":"linux","architecture":"` + runtime.GOARCH + `"}}]}`},
		{"config blob", `{"config":{"digest":"sha256:abc?admin"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				_, _ = io.WriteString(w, tc.document)
			}))
			defer registry.Close()
			r := testRegistryResolver(t, insecureRewrite("reg.example", registry.URL))
			if _, err := r.resolve(context.Background(), "reg.example/app@sha256:abc"); err == nil || !strings.Contains(err.Error(), "invalid") {
				t.Fatalf("malformed descriptor digest was not rejected: %v", err)
			}
			if requests.Load() != 1 {
				t.Fatalf("registry requests = %d, want only the initial manifest", requests.Load())
			}
		})
	}
}

func TestRegistryResolverRejectsOversizedManifest(t *testing.T) {
	var requests atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = io.WriteString(w, `{"config":{"digest":"sha256:cfg"},"unused":"`+strings.Repeat("x", maxRegistryDocumentBytes)+`"}`)
	}))
	defer registry.Close()
	r := testRegistryResolver(t, insecureRewrite("reg.example", registry.URL))
	if _, err := r.resolve(context.Background(), "reg.example/app@sha256:abc"); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("oversized manifest was not explicitly rejected: %v", err)
	}
	if requests.Load() != 1 {
		t.Fatalf("registry requests = %d, want only the initial manifest", requests.Load())
	}
}

func TestRegistryResolverRejectsOversizedToken(t *testing.T) {
	var baseURL string
	var manifestRequests atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/token" {
			_, _ = io.WriteString(w, `{"token":"`+strings.Repeat("x", maxRegistryTokenBytes)+`"}`)
			return
		}
		manifestRequests.Add(1)
		w.Header().Set("WWW-Authenticate", `Bearer realm="`+baseURL+`/token"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer registry.Close()
	baseURL = registry.URL
	r := testRegistryResolver(t, insecureRewrite("reg.example", registry.URL))
	if _, err := r.resolve(context.Background(), "reg.example/app@sha256:abc"); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("oversized token response was not explicitly rejected: %v", err)
	}
	if manifestRequests.Load() != 1 {
		t.Fatalf("manifest requests = %d, want no authenticated retry", manifestRequests.Load())
	}
}

// TestParseRegistryRewrites covers the AEI_REGISTRY_REWRITE env parsing.
func TestParseRegistryRewrites(t *testing.T) {
	m := parseRegistryRewrites("localhost:5001=http://kind-registry.default.svc:5000, ghcr.io=https://ghcr.io")
	if ep := m["localhost:5001"]; ep.host != "kind-registry.default.svc:5000" || !ep.insecure {
		t.Errorf("localhost rewrite = %+v, want insecure kind-registry.default.svc:5000", ep)
	}
	if ep := m["ghcr.io"]; ep.host != "ghcr.io" || ep.insecure {
		t.Errorf("ghcr rewrite = %+v, want secure ghcr.io", ep)
	}
	if len(parseRegistryRewrites("")) != 0 {
		t.Error("empty env should yield no rewrites")
	}
}

func TestRegistryResolverRejectsNonASCIIRewrites(t *testing.T) {
	for _, tc := range []struct{ name, config string }{
		{"destination", "reg.example=http://ｌｏｃａｌｈｏｓｔ:5000"},
		{"source", "ｒｅｇ.example=http://localhost:5000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := newRegistryResolver(parseRegistryRewrites(tc.config)); err == nil || !strings.Contains(err.Error(), "non-ASCII") {
				t.Fatalf("non-ASCII registry rewrite was not rejected: %v", err)
			}
		})
	}
	if _, err := newRegistryResolver(parseRegistryRewrites("reg.example=https://xn--bcher-kva.example")); err != nil {
		t.Fatalf("punycode rewrite was rejected: %v", err)
	}
}
