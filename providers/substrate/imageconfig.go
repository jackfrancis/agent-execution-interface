package substrate

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// entrypointResolver reads the process command (Entrypoint ++ Cmd) a container image
// declares, which the durable provider stamps onto the ActorTemplate. ate — unlike a
// normal container runtime or the isolated AEI substrates (k8s Job / agent-sandbox) —
// does NOT derive the OCI Process.Args from the image, so an ActorTemplate with no
// command yields empty Args and gVisor rejects it ("Spec.Process.Arg must be
// defined"). Resolving the command from the image keeps the durable contract
// identical to the isolated one: the app ships an image with an ENTRYPOINT and
// declares its command nowhere else (no CRD field, no per-substrate app code).
type entrypointResolver interface {
	resolve(ctx context.Context, imageRef string) ([]string, error)
}

// acceptManifests asks for both OCI and Docker image manifests and indexes, so the
// resolver handles single-arch images and multi-arch indexes from either tooling.
const acceptManifests = "application/vnd.oci.image.index.v1+json," +
	"application/vnd.oci.image.manifest.v1+json," +
	"application/vnd.docker.distribution.manifest.list.v2+json," +
	"application/vnd.docker.distribution.manifest.v2+json"

const (
	// maxRefPreview and maxDigestPreview bound how much of an image ref or digest an
	// error quotes: the error ends up in the AgentRun status, whose condition message
	// is size-limited, and both values can be arbitrarily long.
	maxRefPreview    = 256
	maxDigestPreview = 80
	// maxImageRepositoryLength is the usual limit on a repository path (after
	// Docker Hub normalization), independent of the registry host;
	// maxImageRegistryLength fits a 253-character DNS name plus ":" and a port.
	// Together they keep request URLs (quoted by HTTP errors) bounded.
	maxImageRepositoryLength = 255
	maxImageRegistryLength   = 253 + len(":65535")

	registryDialAttemptTimeout = 5 * time.Second
	maxRegistryDocumentBytes   = 16 << 20
	maxRegistryTokenBytes      = 1 << 20
)

// registryEndpoint is the address the controller actually dials for a registry, which
// may differ from the host in the image ref. On kind the app image is published as
// localhost:5001/... (what the ate NODES pull via containerd), but the controller POD
// cannot reach that host; it dials the same registry in-cluster (e.g. an
// http://kind-registry.default.svc:5000 Service). insecure selects plain HTTP.
type registryEndpoint struct {
	host     string
	insecure bool
}

// registryResolver reads image configs over the registry HTTP API (v2). It adds no
// third-party dependency — the package stays net/http-only. Durable images are always
// digest-pinned, so it resolves the manifest + config for a single digest, following
// a Bearer-token challenge when the registry issues one (anonymous pulls from public
// registries) and an image index down to this platform's manifest. Every document is
// content-addressed: the top-level manifest or index, the platform manifest and the
// config blob are each hashed, as the exact bytes the registry sent, against the digest
// that named them before they are decoded, so neither the registry nor anything on the
// path to it can change the command stamped for a digest-pinned image.
type registryResolver struct {
	hc             *http.Client
	rewrites       map[string]registryEndpoint
	trustedOrigins map[string]struct{} // exact administrator-configured rewrite destinations
	trustedDials   map[string]struct{} // host:port pairs allowed to resolve internally
}

func newRegistryResolver(rewrites map[string]registryEndpoint) (*registryResolver, error) {
	r := &registryResolver{
		rewrites: rewrites, trustedOrigins: map[string]struct{}{}, trustedDials: map[string]struct{}{},
	}
	for from, ep := range rewrites {
		if !asciiRegistryHost(from) || !asciiRegistryHost(ep.host) {
			return nil, fmt.Errorf("registry rewrite %q has a non-ASCII hostname; use an ASCII/punycode host", from)
		}
		scheme := "https"
		if ep.insecure {
			scheme = "http"
		}
		u := &url.URL{Scheme: scheme, Host: ep.host}
		r.trustedOrigins[registryOrigin(u)] = struct{}{}
		r.trustedDials[registryAddress(u)] = struct{}{}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil // a proxy would resolve the destination after our address check
	transport.DialContext = r.dialContext
	transport.ForceAttemptHTTP2 = false // avoid reusing a connection for another origin without a checked dial
	r.hc = &http.Client{Timeout: 30 * time.Second, Transport: transport, CheckRedirect: r.checkRedirect}
	return r, nil
}

// closeIdleConnections drops the resolver's idle registry connections; requests
// in flight are unaffected.
func (r *registryResolver) closeIdleConnections() { r.hc.CloseIdleConnections() }

func asciiRegistryHost(host string) bool {
	for i := 0; i < len(host); i++ {
		if host[i] > 0x7f {
			return false
		}
	}
	return true
}

func registryAddress(u *url.URL) string {
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return net.JoinHostPort(strings.ToLower(u.Hostname()), port)
}

func registryOrigin(u *url.URL) string {
	return strings.ToLower(u.Scheme) + "://" + registryAddress(u)
}

func (r *registryResolver) trustedOrigin(u *url.URL) bool {
	_, ok := r.trustedOrigins[registryOrigin(u)]
	return ok
}

func (r *registryResolver) validateDestination(u *url.URL) error {
	if !asciiRegistryHost(u.Hostname()) {
		return fmt.Errorf("registry destination %q has a non-ASCII hostname", u.Redacted())
	}
	if u.User != nil || u.Hostname() == "" || (u.Scheme != "https" && (u.Scheme != "http" || !r.trustedOrigin(u))) {
		return fmt.Errorf("registry destination %q requires HTTPS or an administrator rewrite", u.Redacted())
	}
	if _, trustedDial := r.trustedDials[registryAddress(u)]; trustedDial && !r.trustedOrigin(u) {
		return fmt.Errorf("registry destination %q is not an approved rewrite origin", u.Redacted())
	}
	if addr, err := netip.ParseAddr(u.Hostname()); err == nil && !publicRegistryIP(addr) && !r.trustedOrigin(u) {
		return fmt.Errorf("registry destination %q is not publicly routable", u.Redacted())
	}
	return nil
}

var nonPublicRegistryPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
}

func publicRegistryIP(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsGlobalUnicast() || addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast() {
		return false
	}
	for _, prefix := range nonPublicRegistryPrefixes {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}

// dialContext dials the vetted IP itself; resolving a hostname separately and
// then letting net.Dial resolve it again would permit a DNS-rebinding bypass.
func (r *registryResolver) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	if _, ok := r.trustedDials[net.JoinHostPort(strings.ToLower(host), port)]; ok {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("resolve registry host %q: %w", host, err)
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("registry host %q has no addresses", host)
	}
	for _, addr := range addrs {
		ip, ok := netip.AddrFromSlice(addr.IP)
		if !ok || !publicRegistryIP(ip) {
			return nil, fmt.Errorf("registry host %q resolves to a non-public address", host)
		}
	}
	return dialRegistryAddresses(ctx, network, host, port, addrs, (&net.Dialer{}).DialContext)
}

func dialRegistryAddresses(ctx context.Context, network, host, port string, addrs []net.IPAddr, dial func(context.Context, string, string) (net.Conn, error)) (net.Conn, error) {
	var dialErr error
	for i, addr := range addrs {
		timeout := registryDialAttemptTimeout
		if deadline, ok := ctx.Deadline(); ok {
			if share := time.Until(deadline) / time.Duration(len(addrs)-i); share < timeout {
				timeout = share
			}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		conn, err := dial(attemptCtx, network, net.JoinHostPort(addr.IP.String(), port))
		cancel()
		if err == nil {
			return conn, nil
		}
		dialErr = err
	}
	return nil, fmt.Errorf("dial registry host %q: %w", host, dialErr)
}

func (r *registryResolver) checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return fmt.Errorf("registry redirected more than 10 times")
	}
	if err := r.validateDestination(req.URL); err != nil {
		return err
	}
	if r.trustedOrigin(req.URL) && registryOrigin(req.URL) != registryOrigin(via[len(via)-1].URL) {
		return fmt.Errorf("registry redirected to a different administrator-approved internal origin")
	}
	if !strings.EqualFold(req.URL.Host, via[0].URL.Host) {
		req.Header.Del("Authorization")
	}
	return nil
}

// resolve returns the image's Entrypoint ++ Cmd (the OCI process args), erroring if
// the image declares neither (a durable actor needs a process command). The ref must
// be pinned to a sha256 or sha512 digest: a tag names mutable content that cannot be
// verified, and the durable ActorTemplate rejects tags anyway, so a tag ref fails here
// before any registry request.
func (r *registryResolver) resolve(ctx context.Context, imageRef string) ([]string, error) {
	ref := errorPreview(imageRef, maxRefPreview)
	registry, repo, id, err := parseImageRef(imageRef)
	if err != nil {
		return nil, err
	}
	if err := checkContentDigest(id); err != nil {
		return nil, fmt.Errorf("image ref %s must be pinned to a verifiable digest: %w", ref, err)
	}
	host, scheme := r.endpoint(registry)
	s := &regSession{r: r, host: host, scheme: scheme, repo: repo}

	var man manifestDoc
	if err := s.get(ctx, "/manifests/", id, acceptManifests, &man); err != nil {
		return nil, fmt.Errorf("fetch manifest %s: %w", ref, err)
	}
	// An index (multi-arch): pick this platform's manifest and fetch it.
	if len(man.Manifests) > 0 {
		d := pickPlatform(man.Manifests)
		if d == "" {
			return nil, fmt.Errorf("image index %s has no linux/%s manifest", ref, runtime.GOARCH)
		}
		if !validImageDigest(d) {
			return nil, fmt.Errorf("image index %s has invalid manifest digest %s", ref, errorPreview(d, maxDigestPreview))
		}
		if err := checkContentDigest(d); err != nil {
			return nil, fmt.Errorf("image index %s manifest: %w", ref, err)
		}
		man = manifestDoc{}
		if err := s.get(ctx, "/manifests/", d, acceptManifests, &man); err != nil {
			return nil, fmt.Errorf("fetch platform manifest %s: %w", ref, err)
		}
	}
	if man.Config.Digest == "" {
		return nil, fmt.Errorf("manifest %s has no config blob", ref)
	}
	if !validImageDigest(man.Config.Digest) {
		return nil, fmt.Errorf("manifest %s has invalid config digest %s", ref, errorPreview(man.Config.Digest, maxDigestPreview))
	}
	if err := checkContentDigest(man.Config.Digest); err != nil {
		return nil, fmt.Errorf("manifest %s config: %w", ref, err)
	}
	var cfg imageConfigDoc
	if err := s.get(ctx, "/blobs/", man.Config.Digest, "application/json", &cfg); err != nil {
		return nil, fmt.Errorf("fetch image config %s: %w", ref, err)
	}
	cmd := append(append([]string{}, cfg.Config.Entrypoint...), cfg.Config.Cmd...)
	if len(cmd) == 0 {
		return nil, fmt.Errorf("image %s declares no entrypoint or cmd; a durable actor needs a process command (the image must define its runtime entrypoint, as the isolated substrates already require)", ref)
	}
	return cmd, nil
}

// endpoint resolves where to dial a registry: an administrator rewrite may use
// HTTP for an internal dev registry; unconfigured registries use HTTPS and must
// resolve to public addresses.
func (r *registryResolver) endpoint(registry string) (host, scheme string) {
	if ep, ok := r.rewrites[registry]; ok {
		if ep.insecure {
			return ep.host, "http"
		}
		return ep.host, "https"
	}
	return registry, "https"
}

// regSession carries the dialed registry coordinates and a bearer token across the
// manifest + config requests for one image.
type regSession struct {
	r      *registryResolver
	host   string
	scheme string
	repo   string
	token  string
}

// get fetches the content-addressed document at kind+digest (relative to /v2/<repo>),
// verifies the exact response bytes against digest, and only then decodes the JSON
// body into out.
func (s *regSession) get(ctx context.Context, kind, digest, accept string, out any) error {
	body, err := s.do(ctx, s.scheme+"://"+s.host+"/v2/"+s.repo+kind+digest, accept, true)
	if err != nil {
		return err
	}
	defer body.Close()
	data, err := readRegistryBody(body, maxRegistryDocumentBytes)
	if err != nil {
		return err
	}
	if err := verifyContentDigest(data, digest); err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func decodeRegistryJSON(body io.Reader, maxBytes int64, out any) error {
	data, err := readRegistryBody(body, maxBytes)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func readRegistryBody(body io.Reader, maxBytes int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("registry response exceeds %d-byte limit", maxBytes)
	}
	return data, nil
}

// contentDigestHash returns a fresh hash for digest and its expected lowercase-hex
// encoding. Only sha256 and sha512 are accepted, and the encoding must be exactly
// the algorithm's lowercase-hex length (the OCI image-spec form).
func contentDigestHash(digest string) (hash.Hash, string, error) {
	alg, encoded, ok := strings.Cut(digest, ":")
	if !ok {
		return nil, "", fmt.Errorf("invalid digest %s: want <algorithm>:<hex>", errorPreview(digest, maxDigestPreview))
	}
	var h hash.Hash
	switch alg {
	case "sha256":
		h = sha256.New()
	case "sha512":
		h = sha512.New()
	default:
		return nil, "", fmt.Errorf("unsupported digest algorithm %s: want sha256 or sha512", errorPreview(alg, maxDigestPreview))
	}
	if len(encoded) != hex.EncodedLen(h.Size()) || strings.Trim(encoded, "0123456789abcdef") != "" {
		return nil, "", fmt.Errorf("invalid %s digest %s: want %d lowercase hex characters, got %d characters",
			alg, errorPreview(digest, maxDigestPreview), hex.EncodedLen(h.Size()), len(encoded))
	}
	return h, encoded, nil
}

// errorPreview quotes s for an error message, keeping at most max bytes of it and
// stating the full length when it is cut.
func errorPreview(s string, max int) string {
	if len(s) <= max {
		return strconv.Quote(s)
	}
	return fmt.Sprintf("%s... (%d bytes)", strconv.Quote(s[:max]), len(s))
}

// checkContentDigest reports whether digest is one the resolver can verify.
func checkContentDigest(digest string) error {
	_, _, err := contentDigestHash(digest)
	return err
}

// verifyContentDigest hashes data (the exact registry bytes, never re-encoded JSON)
// and fails unless it matches digest.
func verifyContentDigest(data []byte, digest string) error {
	h, encoded, err := contentDigestHash(digest)
	if err != nil {
		return err
	}
	_, _ = h.Write(data)
	if hex.EncodeToString(h.Sum(nil)) != encoded {
		return fmt.Errorf("registry content does not match digest %s", digest)
	}
	return nil
}

// do issues the GET, transparently answering a single Bearer-token challenge.
func (s *regSession) do(ctx context.Context, u, accept string, mayAuth bool) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	if err := s.r.validateDestination(req.URL); err != nil {
		return nil, err
	}
	req.Header.Set("Accept", accept)
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
	}
	resp, err := s.r.hc.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized && mayAuth {
		challenge := resp.Header.Get("WWW-Authenticate")
		_ = resp.Body.Close()
		if err := s.authenticate(ctx, resp.Request.URL, challenge); err != nil {
			return nil, fmt.Errorf("registry auth: %w", err)
		}
		return s.do(ctx, u, accept, false) // retry once with the token, no further auth
	}
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("GET %s: %s: %s", u, resp.Status, strings.TrimSpace(string(b)))
	}
	return resp.Body, nil
}

// authenticate handles a `Bearer realm=...,service=...,scope=...` challenge by
// fetching an anonymous token from the realm. Private-registry credentials (from the
// cluster's imagePullSecrets) would be set as Basic auth on this request — the prod
// extension point; anonymous covers a kind dev registry and public registries.
func (s *regSession) authenticate(ctx context.Context, issuer *url.URL, challenge string) error {
	realm, params := parseChallenge(challenge)
	if realm == "" {
		return fmt.Errorf("unsupported auth challenge %q", challenge)
	}
	u, err := url.Parse(realm)
	if err != nil {
		return fmt.Errorf("parse token realm: %w", err)
	}
	if err := s.r.validateDestination(u); err != nil {
		return err
	}
	if s.r.trustedOrigin(u) && registryOrigin(u) != registryOrigin(issuer) {
		return fmt.Errorf("token realm must not target another administrator-approved internal origin")
	}
	q := u.Query()
	if v := params["service"]; v != "" {
		q.Set("service", v)
	}
	if v := params["scope"]; v != "" {
		q.Set("scope", v)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	resp, err := s.r.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("token endpoint %s: %s", u.Host, resp.Status)
	}
	var tok struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := decodeRegistryJSON(resp.Body, maxRegistryTokenBytes, &tok); err != nil {
		return fmt.Errorf("decode token: %w", err)
	}
	if s.token = tok.Token; s.token == "" {
		s.token = tok.AccessToken
	}
	if s.token == "" {
		return fmt.Errorf("token endpoint %s returned no token", u.Host)
	}
	return nil
}

var (
	imageRepositoryComponent = regexp.MustCompile(`^[a-z0-9]+(?:(?:[._]|__|[-]+)[a-z0-9]+)*$`)
	imageTag                 = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)
	imageDigest              = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_+.-]*:[A-Za-z0-9=_-]+$`)
)

func validImageDigest(digest string) bool { return imageDigest.MatchString(digest) }

func validImageRepository(repo string) bool {
	for _, component := range strings.Split(repo, "/") {
		if !imageRepositoryComponent.MatchString(component) {
			return false
		}
	}
	return true
}

func validImageRegistry(host string) bool {
	u, err := url.Parse("https://" + host + "/")
	return err == nil && u.User == nil && u.Host == host && u.Hostname() != "" &&
		u.Path == "/" && u.RawQuery == "" && u.Fragment == ""
}

// parseImageRef splits a (digest-pinned) image ref into registry, repository, and the
// digest/tag reference. A first path segment that looks like a host (has '.'/':' or is
// localhost) is the registry; otherwise the ref is a Docker Hub short name.
func parseImageRef(ref string) (registry, repo, id string, err error) {
	name := ref
	digestRef := false
	if i := strings.LastIndex(ref, "@"); i >= 0 {
		name, id = ref[:i], ref[i+1:]
		digestRef = true
	} else if i := strings.LastIndex(ref, ":"); i >= 0 && !strings.Contains(ref[i+1:], "/") {
		name, id = ref[:i], ref[i+1:] // a tag: parsed here, but resolve requires a digest
	}
	if name == "" || id == "" {
		return "", "", "", fmt.Errorf("image ref %s: expected <registry>/<repo>@<digest>", errorPreview(ref, maxRefPreview))
	}
	slash := strings.IndexByte(name, '/')
	if slash < 0 || !isRegistryHost(name[:slash]) {
		repo = name // Docker Hub short/official ref
		if !strings.Contains(repo, "/") {
			repo = "library/" + repo
		}
		registry = "registry-1.docker.io"
	} else {
		registry, repo = name[:slash], name[slash+1:]
	}
	if len(repo) > maxImageRepositoryLength {
		return "", "", "", fmt.Errorf("image ref %s: repository path is %d characters, over the %d-character limit", errorPreview(ref, maxRefPreview), len(repo), maxImageRepositoryLength)
	}
	if len(registry) > maxImageRegistryLength {
		return "", "", "", fmt.Errorf("image ref %s: registry host is %d characters, over the %d-character limit", errorPreview(ref, maxRefPreview), len(registry), maxImageRegistryLength)
	}
	if !validImageRegistry(registry) || !validImageRepository(repo) ||
		(digestRef && !validImageDigest(id)) || (!digestRef && !imageTag.MatchString(id)) {
		return "", "", "", fmt.Errorf("image ref %s: invalid registry, repository, tag or digest", errorPreview(ref, maxRefPreview))
	}
	return registry, repo, id, nil
}

// isRegistryHost reports whether the first ref segment is a registry host rather than
// the first element of a Docker Hub repository path.
func isRegistryHost(s string) bool {
	return s == "localhost" || strings.ContainsAny(s, ".:")
}

// pickPlatform selects this platform's manifest digest from an index, preferring
// linux/<GOARCH>, then any linux manifest, then the first entry. The entrypoint is
// almost always identical across an image's architectures, so this only matters for
// odd multi-arch images with per-arch entrypoints.
func pickPlatform(ms []manifestEntry) string {
	for _, m := range ms {
		if m.Platform.OS == "linux" && m.Platform.Architecture == runtime.GOARCH {
			return m.Digest
		}
	}
	for _, m := range ms {
		if m.Platform.OS == "linux" {
			return m.Digest
		}
	}
	if len(ms) > 0 {
		return ms[0].Digest
	}
	return ""
}

// parseChallenge parses a `Bearer realm="...",service="...",scope="..."` header into
// the realm and the remaining parameters.
func parseChallenge(h string) (realm string, params map[string]string) {
	params = map[string]string{}
	h = strings.TrimSpace(h)
	if !strings.HasPrefix(strings.ToLower(h), "bearer ") {
		return "", params
	}
	for _, part := range splitOutsideQuotes(h[len("Bearer "):]) {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), `"`)
		if k == "realm" {
			realm = v
		} else {
			params[k] = v
		}
	}
	return realm, params
}

// splitOutsideQuotes splits s on commas that are not inside double quotes (a scope
// value like `repository:x:pull,push` contains a comma).
func splitOutsideQuotes(s string) []string {
	var out []string
	var b strings.Builder
	inQuote := false
	for _, c := range s {
		switch {
		case c == '"':
			inQuote = !inQuote
			b.WriteRune(c)
		case c == ',' && !inQuote:
			out = append(out, b.String())
			b.Reset()
		default:
			b.WriteRune(c)
		}
	}
	if b.Len() > 0 {
		out = append(out, b.String())
	}
	return out
}

// parseRegistryRewrites reads AEI_REGISTRY_REWRITE — comma-separated <from>=<to> pairs
// that redirect where the controller reads an image's config (the ActorTemplate still
// carries the original ref, which the ate nodes pull). A <to> of http://host is plain
// HTTP (a kind dev registry); https://host or a bare host is HTTPS. Empty ⇒ no
// rewrites: the controller dials each ref's own registry, the production default.
func parseRegistryRewrites(env string) map[string]registryEndpoint {
	m := map[string]registryEndpoint{}
	for _, pair := range strings.Split(env, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		from, to, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		from, to = strings.TrimSpace(from), strings.TrimSpace(to)
		ep := registryEndpoint{host: to}
		switch {
		case strings.HasPrefix(to, "http://"):
			ep.host, ep.insecure = strings.TrimPrefix(to, "http://"), true
		case strings.HasPrefix(to, "https://"):
			ep.host = strings.TrimPrefix(to, "https://")
		}
		if from != "" && ep.host != "" {
			m[from] = ep
		}
	}
	return m
}

type manifestDoc struct {
	MediaType string `json:"mediaType"`
	Config    struct {
		Digest string `json:"digest"`
	} `json:"config"`
	Manifests []manifestEntry `json:"manifests"`
}

type manifestEntry struct {
	Digest   string `json:"digest"`
	Platform struct {
		OS           string `json:"os"`
		Architecture string `json:"architecture"`
	} `json:"platform"`
}

type imageConfigDoc struct {
	Config struct {
		Entrypoint []string `json:"Entrypoint"`
		Cmd        []string `json:"Cmd"`
	} `json:"config"`
}
