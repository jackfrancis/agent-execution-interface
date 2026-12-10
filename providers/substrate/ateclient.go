package substrate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"os"
	"sync"

	authv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	ateapipb "github.com/jackfrancis/agent-execution-interface/providers/substrate/internal/ateapipb"
)

const (
	// These match agent-substrate/substrate's podcertcontroller publisher of
	// live service-DNS ClusterTrustBundles; update them with that publisher.
	serviceDNSSignerName = "servicedns.podcert.ate.dev/identity"
	liveBundleSelector   = "podcert.ate.dev/canarying=live"
	maxCAFileBytes       = 1 << 20
)

// ateClient creates atespaces and actors through the ate-api-server gRPC control
// plane (they are not Kubernetes CRDs). It implements actorEnsurer. The connection
// is dialed lazily and reused; each RPC carries a freshly minted ServiceAccount
// bearer token bound to the ate-api audience, so a long-lived connection never
// carries a stale token.
//
// The client owns its connection. Close retires it: the connection is closed as
// soon as no call is using it, never under a call in flight, and a call made after
// Close (a run that was already under way on the retired launcher) dials its own
// connection, which is closed again when that call finishes.
type ateClient struct {
	opts Options
	kube kubernetes.Interface
	// dial opens the ate-api connection; nil uses dialAPI. Replaced in tests.
	dial func(context.Context) (*grpc.ClientConn, error)

	mu      sync.Mutex
	conn    *grpc.ClientConn       // owned: dialed on first use, closed once retired and idle
	ctrl    ateapipb.ControlClient // set on first use, or injected in tests
	inUse   int                    // calls currently using ctrl
	retired bool                   // Close was called: release conn when inUse reaches 0
}

// newAteClient returns the ate-api client. It never dials here — the first Ensure*
// call opens the connection — so building the provider outside a reachable ate-api
// still succeeds and only a real dispatch pays the connection cost.
func newAteClient(opts Options, kube kubernetes.Interface) actorEnsurer {
	return &ateClient{opts: opts, kube: kube}
}

// control returns the ate-api client for one call, dialing it lazily, and a done
// function the call must invoke when it has finished with it, so a retired
// client knows when its connection is free to close.
func (a *ateClient) control(ctx context.Context) (ateapipb.ControlClient, func(), error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ctrl == nil {
		dial := a.dial
		if dial == nil {
			dial = a.dialAPI
		}
		conn, err := dial(ctx)
		if err != nil {
			return nil, nil, err
		}
		a.conn, a.ctrl = conn, ateapipb.NewControlClient(conn)
	}
	a.inUse++
	return a.ctrl, sync.OnceFunc(a.done), nil
}

func (a *ateClient) done() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.inUse--
	_ = a.releaseIfIdle()
}

// Close retires the client: its connection is closed now if no call is using it,
// otherwise when the last call using it finishes. It is safe to call while runs
// are still provisioning through the client.
func (a *ateClient) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.retired = true
	return a.releaseIfIdle()
}

// releaseIfIdle closes the owned connection of a retired client that no call is
// using. a.mu must be held.
func (a *ateClient) releaseIfIdle() error {
	if !a.retired || a.inUse > 0 || a.conn == nil {
		return nil
	}
	conn := a.conn
	a.conn, a.ctrl = nil, nil
	return conn.Close()
}

// dialAPI dials ate-api, verifying its service certificate before any per-RPC
// ServiceAccount bearer is sent.
func (a *ateClient) dialAPI(ctx context.Context) (*grpc.ClientConn, error) {
	config, err := a.serverTLSConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("ate-api TLS trust: %w", err)
	}
	creds := &reloadingTLSCredentials{
		TransportCredentials: credentials.NewTLS(&tls.Config{MinVersion: config.MinVersion, ServerName: config.ServerName}),
		load:                 a.serverTLSConfig,
		serverName:           config.ServerName,
	}
	conn, err := grpc.NewClient(a.opts.APIEndpoint,
		grpc.WithTransportCredentials(creds),
		grpc.WithPerRPCCredentials(&saTokenCreds{kube: a.kube, ns: a.opts.APITokenNS, sa: a.opts.APITokenSA, audience: a.opts.APIAudience}),
	)
	if err != nil {
		return nil, fmt.Errorf("dial ate-api %s: %w", a.opts.APIEndpoint, err)
	}
	return conn, nil
}

// reloadingTLSCredentials uses native TLS verification with a fresh CA pool on
// each handshake. gRPC keeps one connection, but reconnects after rotation must
// trust the replacement CA and stop trusting the retired one.
type reloadingTLSCredentials struct {
	credentials.TransportCredentials
	load       func(context.Context) (*tls.Config, error)
	serverName string
}

func (c *reloadingTLSCredentials) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	config, err := c.load(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("load ate-api TLS trust: %w", err)
	}
	if config.ServerName != c.serverName {
		return nil, nil, fmt.Errorf("ate-api TLS server name changed while the connection was in use")
	}
	return credentials.NewTLS(config).ClientHandshake(ctx, authority, rawConn)
}

func (c *reloadingTLSCredentials) Clone() credentials.TransportCredentials {
	return &reloadingTLSCredentials{
		TransportCredentials: c.TransportCredentials.Clone(), load: c.load, serverName: c.serverName,
	}
}

func (c *reloadingTLSCredentials) OverrideServerName(name string) error {
	if name != c.serverName {
		return fmt.Errorf("ate-api TLS server name is pinned to %q", c.serverName)
	}
	return nil
}

// serverTLSConfig trusts ate's live service-DNS signer by default. A class may
// instead name an administrator-mounted PEM bundle for a custom ate-api server.
func (a *ateClient) serverTLSConfig(ctx context.Context) (*tls.Config, error) {
	roots := x509.NewCertPool()
	if a.opts.APICAFile != "" {
		file, err := os.Open(a.opts.APICAFile)
		if err != nil {
			return nil, fmt.Errorf("read ate-api CA file: %w", err)
		}
		defer file.Close()
		pem, err := io.ReadAll(io.LimitReader(file, maxCAFileBytes+1))
		if err != nil {
			return nil, fmt.Errorf("read ate-api CA file: %w", err)
		}
		if len(pem) > maxCAFileBytes {
			return nil, fmt.Errorf("ate-api CA file exceeds %d bytes", maxCAFileBytes)
		}
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("ate-api CA file contains no valid certificates")
		}
	} else if err := a.addServiceDNSRoots(ctx, roots); err != nil {
		return nil, err
	}
	// Leave ServerName empty unless explicitly overridden: gRPC derives the TLS
	// peer name from the target authority, independently of the token audience.
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: a.opts.APIServerName}, nil
}

func (a *ateClient) addServiceDNSRoots(ctx context.Context, roots *x509.CertPool) error {
	opts := metav1.ListOptions{LabelSelector: liveBundleSelector}
	list, err := a.kube.CertificatesV1().ClusterTrustBundles().List(ctx, opts)
	type bundle struct{ name, signer, pem string }
	var bundles []bundle
	if apierrors.IsNotFound(err) {
		beta, betaErr := a.kube.CertificatesV1beta1().ClusterTrustBundles().List(ctx, opts)
		if betaErr != nil {
			return fmt.Errorf("list service-DNS ClusterTrustBundles: %w", betaErr)
		}
		for _, b := range beta.Items {
			bundles = append(bundles, bundle{b.Name, b.Spec.SignerName, b.Spec.TrustBundle})
		}
	} else if err != nil {
		return fmt.Errorf("list service-DNS ClusterTrustBundles: %w", err)
	} else {
		for _, b := range list.Items {
			bundles = append(bundles, bundle{b.Name, b.Spec.SignerName, b.Spec.TrustBundle})
		}
	}
	found := false
	for _, b := range bundles {
		if b.signer != serviceDNSSignerName {
			continue
		}
		if !roots.AppendCertsFromPEM([]byte(b.pem)) {
			return fmt.Errorf("service-DNS ClusterTrustBundle %q contains no valid certificates", b.name)
		}
		found = true
	}
	if !found {
		return fmt.Errorf("no live ClusterTrustBundle for signer %q", serviceDNSSignerName)
	}
	return nil
}

// EnsureAtespace creates the atespace, tolerating an existing one (idempotent).
func (a *ateClient) EnsureAtespace(ctx context.Context, name string) error {
	ctrl, done, err := a.control(ctx)
	if err != nil {
		return err
	}
	defer done()
	_, err = ctrl.CreateAtespace(ctx, &ateapipb.CreateAtespaceRequest{
		Atespace: &ateapipb.Atespace{Metadata: &ateapipb.ResourceMetadata{Name: name}},
	})
	return ignoreAlreadyExists(err)
}

// EnsureActor creates the actor from its template, verifying any existing actor
// rather than trusting an AlreadyExists response for the requested name alone.
func (a *ateClient) EnsureActor(ctx context.Context, atespace, name, templateNamespace, templateName string) error {
	ctrl, done, err := a.control(ctx)
	if err != nil {
		return err
	}
	defer done()
	actor, err := ctrl.CreateActor(ctx, &ateapipb.CreateActorRequest{
		Actor: &ateapipb.Actor{
			Metadata:               &ateapipb.ResourceMetadata{Atespace: atespace, Name: name},
			ActorTemplateNamespace: templateNamespace,
			ActorTemplateName:      templateName,
		},
	})
	if status.Code(err) == codes.AlreadyExists {
		return a.VerifyActor(ctx, atespace, name, templateNamespace, templateName)
	}
	if err != nil {
		return err
	}
	return verifyActorReference(actor, atespace, name, templateNamespace, templateName)
}

func (a *ateClient) VerifyActor(ctx context.Context, atespace, name, templateNamespace, templateName string) error {
	ctrl, done, err := a.control(ctx)
	if err != nil {
		return err
	}
	defer done()
	actor, err := ctrl.GetActor(ctx, &ateapipb.GetActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: atespace, Name: name},
	})
	if err != nil {
		return fmt.Errorf("get actor %s/%s: %w", atespace, name, err)
	}
	return verifyActorReference(actor, atespace, name, templateNamespace, templateName)
}

func verifyActorReference(actor *ateapipb.Actor, atespace, name, templateNamespace, templateName string) error {
	if actor == nil || actor.GetMetadata().GetAtespace() != atespace || actor.GetMetadata().GetName() != name {
		return fmt.Errorf("actor %s/%s lookup returned a different actor", atespace, name)
	}
	if actor.GetActorTemplateNamespace() != templateNamespace || actor.GetActorTemplateName() != templateName {
		return fmt.Errorf("actor %s/%s references a different ActorTemplate (want %s/%s)", atespace, name, templateNamespace, templateName)
	}
	return nil
}

// ignoreAlreadyExists keeps atespace creation idempotent across re-dispatches.
func ignoreAlreadyExists(err error) error {
	if err == nil || status.Code(err) == codes.AlreadyExists {
		return nil
	}
	return err
}

// saTokenCreds is a gRPC per-RPC credential that mints a short-lived ServiceAccount
// token (TokenRequest) bound to the ate-api audience for each call, mirroring how
// kubectl-ate authenticates to ate-api-server.
type saTokenCreds struct {
	kube     kubernetes.Interface
	ns, sa   string
	audience string
}

func (c *saTokenCreds) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	exp := int64(3600)
	tr, err := c.kube.CoreV1().ServiceAccounts(c.ns).CreateToken(ctx, c.sa,
		&authv1.TokenRequest{Spec: authv1.TokenRequestSpec{Audiences: []string{c.audience}, ExpirationSeconds: &exp}},
		metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("mint ate-api token (sa %s/%s): %w", c.ns, c.sa, err)
	}
	return map[string]string{"authorization": "Bearer " + tr.Status.Token}, nil
}

func (c *saTokenCreds) RequireTransportSecurity() bool { return true }
