package substrate

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

// insecureRewrite points a registry host at an httptest server (plain HTTP).
func insecureRewrite(from, tsURL string) map[string]registryEndpoint {
	return map[string]registryEndpoint{from: {host: strings.TrimPrefix(tsURL, "http://"), insecure: true}}
}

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

	r := newRegistryResolver(insecureRewrite("localhost:5001", ts.URL))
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

	r := newRegistryResolver(insecureRewrite("reg.example", ts.URL))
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
			r := newRegistryResolver(insecureRewrite("reg.example", registry.URL))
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
	r := newRegistryResolver(nil)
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
			r := newRegistryResolver(insecureRewrite("reg.example", registry.URL))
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
	r := newRegistryResolver(rewrites)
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

func TestRegistryRedirectDoesNotForwardBearerToAnotherHost(t *testing.T) {
	r := newRegistryResolver(nil)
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

	r := newRegistryResolver(insecureRewrite("reg.io", ts.URL))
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

	r := newRegistryResolver(insecureRewrite("reg.io", ts.URL))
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
	}
	for _, c := range cases {
		reg, repo, id, err := parseImageRef(c.ref)
		if err != nil || reg != c.reg || repo != c.repo || id != c.id {
			t.Errorf("parseImageRef(%q) = (%q,%q,%q,%v), want (%q,%q,%q)", c.ref, reg, repo, id, err, c.reg, c.repo, c.id)
		}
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
