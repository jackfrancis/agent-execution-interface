package substrate

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	certsv1 "k8s.io/api/certificates/v1"
	certsv1beta1 "k8s.io/api/certificates/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/jackfrancis/agent-execution-interface/aei"
	ateapipb "github.com/jackfrancis/agent-execution-interface/providers/substrate/internal/ateapipb"
)

// fakeControlServer is an in-memory ate-api Control server for the client adapter
// tests: it records creations and can simulate an AlreadyExists.
type fakeControlServer struct {
	ateapipb.UnimplementedControlServer
	spaces  []string
	actors  []string
	already bool
	actor   *ateapipb.Actor
	gets    []string
	getErr  error
}

func (s *fakeControlServer) CreateAtespace(_ context.Context, req *ateapipb.CreateAtespaceRequest) (*ateapipb.Atespace, error) {
	if s.already {
		return nil, status.Error(codes.AlreadyExists, "exists")
	}
	s.spaces = append(s.spaces, req.GetAtespace().GetMetadata().GetName())
	return req.GetAtespace(), nil
}

func (s *fakeControlServer) CreateActor(_ context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
	if s.already {
		return nil, status.Error(codes.AlreadyExists, "exists")
	}
	a := req.GetActor()
	s.actors = append(s.actors, a.GetMetadata().GetAtespace()+"/"+a.GetMetadata().GetName()+"<-"+a.GetActorTemplateNamespace()+"/"+a.GetActorTemplateName())
	s.actor = a
	return a, nil
}

func (s *fakeControlServer) GetActor(_ context.Context, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error) {
	s.gets = append(s.gets, req.GetActor().GetAtespace()+"/"+req.GetActor().GetName())
	if s.getErr != nil {
		return nil, s.getErr
	}
	if s.actor == nil {
		return nil, status.Error(codes.NotFound, "actor not found")
	}
	return s.actor, nil
}

// dialFake serves fakeControlServer over an in-memory bufconn and returns an
// ateClient whose ControlClient is wired to it (bypassing the TLS/token dial).
func dialFake(t *testing.T, srv *fakeControlServer) *ateClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	ateapipb.RegisterControlServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &ateClient{ctrl: ateapipb.NewControlClient(conn)}
}

// TestAteClientEnsureCreatesAtespaceAndActor: the adapter sends the atespace/actor
// creations with the fields AEI sets (atespace, name, template ref).
func TestAteClientEnsureCreatesAtespaceAndActor(t *testing.T) {
	srv := &fakeControlServer{}
	a := dialFake(t, srv)

	if err := a.EnsureAtespace(context.Background(), "aei"); err != nil {
		t.Fatalf("EnsureAtespace: %v", err)
	}
	if err := a.EnsureActor(context.Background(), "aei", "gofer", "aei-actors", "gofer"); err != nil {
		t.Fatalf("EnsureActor: %v", err)
	}
	if len(srv.spaces) != 1 || srv.spaces[0] != "aei" {
		t.Errorf("spaces = %v, want [aei]", srv.spaces)
	}
	want := "aei/gofer<-aei-actors/gofer"
	if len(srv.actors) != 1 || srv.actors[0] != want {
		t.Errorf("actors = %v, want [%s]", srv.actors, want)
	}
}

// TestAteClientToleratesAlreadyExists: a re-ensure of an existing atespace/actor is
// success (idempotent).
func TestAteClientToleratesAlreadyExists(t *testing.T) {
	srv := &fakeControlServer{already: true, actor: &ateapipb.Actor{
		Metadata:               &ateapipb.ResourceMetadata{Atespace: "aei", Name: "gofer"},
		ActorTemplateNamespace: "aei-actors", ActorTemplateName: "gofer",
	}}
	a := dialFake(t, srv)

	if err := a.EnsureAtespace(context.Background(), "aei"); err != nil {
		t.Errorf("AlreadyExists atespace should be tolerated: %v", err)
	}
	if err := a.EnsureActor(context.Background(), "aei", "gofer", "aei-actors", "gofer"); err != nil {
		t.Errorf("AlreadyExists actor should be tolerated: %v", err)
	}
	if len(srv.gets) != 1 || srv.gets[0] != "aei/gofer" {
		t.Errorf("existing actor was not fetched by atespace/name: %v", srv.gets)
	}
}

func TestAteClientRejectsExistingActorWithDifferentTemplate(t *testing.T) {
	for _, tc := range []struct {
		name, templateNS, templateName string
	}{
		{"namespace", "other", "gofer"},
		{"name", "aei-actors", "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &fakeControlServer{already: true, actor: &ateapipb.Actor{
				Metadata:               &ateapipb.ResourceMetadata{Atespace: "aei", Name: "gofer"},
				ActorTemplateNamespace: tc.templateNS, ActorTemplateName: tc.templateName,
			}}
			a := dialFake(t, srv)
			if err := a.EnsureActor(context.Background(), "aei", "gofer", "aei-actors", "gofer"); err == nil || !strings.Contains(err.Error(), "different ActorTemplate") {
				t.Fatalf("existing actor template mismatch was accepted: %v", err)
			}
			if len(srv.gets) != 1 || srv.gets[0] != "aei/gofer" {
				t.Fatalf("actor lookup = %v, want [aei/gofer]", srv.gets)
			}
		})
	}
}

func TestDispatchRejectsActorTemplateMismatchBeforeSend(t *testing.T) {
	var sent atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sent.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer router.Close()
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"actor": "{app}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control", "routerURL": router.URL,
	}})
	spec := aei.RunSpec{ID: "run-a", App: "gofer", AppNamespace: "team-a", Image: "reg/gofer@sha256:abc"}
	actor, atespace := opts.resolveActor(spec)
	srv := &fakeControlServer{already: true, actor: &ateapipb.Actor{
		Metadata:               &ateapipb.ResourceMetadata{Atespace: atespace, Name: actor},
		ActorTemplateNamespace: opts.TemplateNamespace, ActorTemplateName: "other",
	}}
	l := New(&http.Client{}, opts)
	l.dyn, l.actors, l.entry = fakeDyn(), dialFake(t, srv), &fakeResolver{cmd: []string{"/runtime"}}
	if _, err := l.Dispatch(context.Background(), spec, aei.Credential{Kind: aei.Ticket, Value: "ticket"}); err == nil || !strings.Contains(err.Error(), "different ActorTemplate") {
		t.Fatalf("dispatch to mismatched actor was not rejected: %v", err)
	}
	if sent.Load() != 0 {
		t.Fatalf("mismatched actor reached the router %d times", sent.Load())
	}
}

func TestDispatchRechecksActorAfterWarm(t *testing.T) {
	var sent atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sent.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer router.Close()
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"actor": "{app}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control", "routerURL": router.URL,
	}})
	spec := aei.RunSpec{ID: "run-a", App: "gofer", AppNamespace: "team-a", Image: "reg/gofer@sha256:abc"}
	srv := &fakeControlServer{}
	l := New(&http.Client{}, opts)
	l.dyn, l.actors, l.entry = fakeDyn(), dialFake(t, srv), &fakeResolver{cmd: []string{"/runtime"}}
	if err := l.Warm(context.Background(), spec); err != nil {
		t.Fatalf("warm: %v", err)
	}
	srv.actor.ActorTemplateName = "other"
	if _, err := l.Dispatch(context.Background(), spec, aei.Credential{Kind: aei.Ticket, Value: "ticket"}); err == nil || !strings.Contains(err.Error(), "different ActorTemplate") {
		t.Fatalf("cached actor template mismatch was not rejected: %v", err)
	}
	if sent.Load() != 0 {
		t.Fatalf("changed actor reached the router %d times", sent.Load())
	}
}

func serviceCertificate(t *testing.T, serverName string) (tls.Certificate, []byte) {
	t.Helper()
	_, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ate CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	_, serverKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	server := &x509.Certificate{
		SerialNumber: big.NewInt(2), DNSNames: []string{serverName},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, server, caCert, serverKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{serverDER, caDER}, PrivateKey: serverKey},
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
}

func liveServiceBundle(ca []byte) *certsv1.ClusterTrustBundle {
	return &certsv1.ClusterTrustBundle{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "servicedns.podcert.ate.dev:identity:primary-bundle",
			Labels: map[string]string{"podcert.ate.dev/canarying": "live"},
		},
		Spec: certsv1.ClusterTrustBundleSpec{SignerName: serviceDNSSignerName, TrustBundle: string(ca)},
	}
}

func TestAteClientVerifiesServerBeforeBearer(t *testing.T) {
	serverCert, trustedCA := serviceCertificate(t, defaultAPIAudience)
	localCert, localCA := serviceCertificate(t, "localhost")
	_, otherCA := serviceCertificate(t, defaultAPIAudience)
	for _, tc := range []struct {
		name, serverName, audience, endpointHost, wantErr string
		cert                                              tls.Certificate
		ca                                                []byte
		tlsVersion                                        uint16
	}{
		{name: "trusted service DNS", cert: serverCert, ca: trustedCA, serverName: defaultAPIAudience, audience: defaultAPIAudience, tlsVersion: tls.VersionTLS13},
		{name: "trusted TLS 1.2 server", cert: serverCert, ca: trustedCA, serverName: defaultAPIAudience, audience: defaultAPIAudience, tlsVersion: tls.VersionTLS12},
		{name: "token audience differs from TLS host", cert: localCert, ca: localCA, audience: "other-token-audience", endpointHost: "localhost", tlsVersion: tls.VersionTLS13},
		{name: "untrusted service DNS", cert: serverCert, ca: otherCA, serverName: defaultAPIAudience, audience: defaultAPIAudience, tlsVersion: tls.VersionTLS13, wantErr: "certificate signed by unknown authority"},
		{name: "wrong server name", cert: serverCert, ca: trustedCA, serverName: "other.ate-system.svc", audience: defaultAPIAudience, tlsVersion: tls.VersionTLS13, wantErr: "certificate is valid for"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bindHost := "127.0.0.1"
			if tc.endpointHost != "" {
				bindHost = tc.endpointHost
			}
			listener, err := net.Listen("tcp", net.JoinHostPort(bindHost, "0"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			server := &fakeControlServer{}
			var rpcCalls atomic.Int32
			gs := grpc.NewServer(
				grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{tc.cert}, MinVersion: tc.tlsVersion, MaxVersion: tc.tlsVersion})),
				grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
					rpcCalls.Add(1)
					md, _ := metadata.FromIncomingContext(ctx)
					if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer test-token" {
						return nil, status.Error(codes.Unauthenticated, "missing token")
					}
					return handler(ctx, req)
				}),
			)
			ateapipb.RegisterControlServer(gs, server)
			go func() { _ = gs.Serve(listener) }()
			t.Cleanup(gs.Stop)

			kube := fake.NewSimpleClientset(liveServiceBundle(tc.ca))
			var tokenCalls atomic.Int32
			kube.PrependReactor("create", "serviceaccounts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "token" {
					return false, nil, nil
				}
				tokenCalls.Add(1)
				request, ok := a.(k8stesting.CreateAction)
				if !ok {
					t.Errorf("TokenRequest action has type %T", a)
				} else if tr, ok := request.GetObject().(*authv1.TokenRequest); !ok || len(tr.Spec.Audiences) != 1 || tr.Spec.Audiences[0] != tc.audience {
					t.Errorf("TokenRequest audience does not match configured %q", tc.audience)
				}
				return true, &authv1.TokenRequest{Status: authv1.TokenRequestStatus{Token: "test-token"}}, nil
			})
			endpoint := listener.Addr().String()
			if tc.endpointHost != "" {
				_, port, _ := net.SplitHostPort(endpoint)
				endpoint = net.JoinHostPort(tc.endpointHost, port)
			}
			client := &ateClient{opts: Options{
				APIEndpoint: endpoint, APIAudience: tc.audience,
				APIServerName: tc.serverName, APITokenSA: defaultAPITokenSA, APITokenNS: defaultAPITokenNS,
			}, kube: kube}
			t.Cleanup(func() {
				if client.conn != nil {
					_ = client.conn.Close()
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err = client.EnsureAtespace(ctx, "aei")
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || tokenCalls.Load() != 0 || rpcCalls.Load() != 0 {
					t.Fatalf("TLS peer rejection: err=%v, want %q, tokens=%d, requests=%d", err, tc.wantErr, tokenCalls.Load(), rpcCalls.Load())
				}
				return
			}
			if err != nil || tokenCalls.Load() != 1 || rpcCalls.Load() != 1 || len(server.spaces) != 1 || server.spaces[0] != "aei" {
				t.Fatalf("trusted server: err=%v, tokens=%d, requests=%v", err, tokenCalls.Load(), server.spaces)
			}
		})
	}
}

func TestAteClientReloadsTrustOnReconnect(t *testing.T) {
	for _, source := range []string{"live ClusterTrustBundle", "mounted CA file"} {
		t.Run(source, func(t *testing.T) {
			firstCert, firstCA := serviceCertificate(t, defaultAPIAudience)
			secondCert, secondCA := serviceCertificate(t, defaultAPIAudience)
			kube := fake.NewSimpleClientset(liveServiceBundle(firstCA))
			caPath := ""
			if source == "mounted CA file" {
				caPath = filepath.Join(t.TempDir(), "ate-ca.pem")
				if err := os.WriteFile(caPath, firstCA, 0600); err != nil {
					t.Fatal(err)
				}
			}
			var receivedRPCs atomic.Int32
			kube.PrependReactor("create", "serviceaccounts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "token" {
					return false, nil, nil
				}
				return true, &authv1.TokenRequest{Status: authv1.TokenRequestStatus{Token: "test-token"}}, nil
			})

			address := "127.0.0.1:0"
			var server *grpc.Server
			start := func(cert tls.Certificate) {
				if server != nil {
					server.Stop() // close the existing client connection, but reuse its ClientConn
				}
				listener, err := net.Listen("tcp", address)
				if err != nil {
					t.Fatal(err)
				}
				address = listener.Addr().String()
				server = grpc.NewServer(
					grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})),
					grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
						receivedRPCs.Add(1)
						md, _ := metadata.FromIncomingContext(ctx)
						if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer test-token" {
							return nil, status.Error(codes.Unauthenticated, "missing token")
						}
						return handler(ctx, req)
					}),
				)
				ateapipb.RegisterControlServer(server, &fakeControlServer{})
				current := server
				go func() { _ = current.Serve(listener) }()
			}
			start(firstCert)
			client := &ateClient{opts: Options{
				APIEndpoint: address, APIServerName: defaultAPIAudience, APIAudience: defaultAPIAudience,
				APITokenSA: defaultAPITokenSA, APITokenNS: defaultAPITokenNS, APICAFile: caPath,
			}, kube: kube}
			t.Cleanup(func() {
				if client.conn != nil {
					_ = client.conn.Close()
				}
				server.Stop()
			})
			ensure := func(name string, wantCertificateFailure bool) error {
				deadline := time.Now().Add(10 * time.Second)
				var last error
				for time.Now().Before(deadline) {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					last = client.EnsureAtespace(ctx, name)
					cancel()
					if last == nil || (wantCertificateFailure && strings.Contains(last.Error(), "certificate signed by unknown authority")) {
						return last
					}
					time.Sleep(50 * time.Millisecond)
				}
				return last
			}
			if err := ensure("first", false); err != nil {
				t.Fatalf("original CA was not trusted: %v", err)
			}
			if got := receivedRPCs.Load(); got != 1 {
				t.Fatalf("original CA: received RPCs=%d, want 1", got)
			}
			if source == "mounted CA file" {
				if err := os.WriteFile(caPath, secondCA, 0600); err != nil {
					t.Fatal(err)
				}
			} else {
				bundle, err := kube.CertificatesV1().ClusterTrustBundles().Get(context.Background(), liveServiceBundle(nil).Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				bundle.Spec.TrustBundle = string(secondCA)
				if _, err := kube.CertificatesV1().ClusterTrustBundles().Update(context.Background(), bundle, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			start(secondCert)
			client.conn.ResetConnectBackoff()
			if err := ensure("replacement", false); err != nil || receivedRPCs.Load() != 2 {
				t.Fatalf("replacement CA: err=%v, received RPCs=%d", err, receivedRPCs.Load())
			}
			start(firstCert) // the old CA is now retired; the same client must not trust it
			client.conn.ResetConnectBackoff()
			// During reconnect, minting per-RPC metadata does not imply delivery.
			// The retired-CA server must never receive the bearer.
			if err := ensure("retired", true); err == nil || !strings.Contains(err.Error(), "certificate signed by unknown authority") || receivedRPCs.Load() != 2 {
				t.Fatalf("retired CA: err=%v, received RPCs=%d", err, receivedRPCs.Load())
			}
		})
	}
}

func TestAteClientTrustSources(t *testing.T) {
	cert, ca := serviceCertificate(t, defaultAPIAudience)
	base := Options{APIEndpoint: defaultAPIEndpoint, APIAudience: defaultAPIAudience}
	verify := func(t *testing.T, cfg *tls.Config) {
		t.Helper()
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		if cfg.ServerName != "" {
			t.Fatalf("default TLS server name = %q, want gRPC target authority", cfg.ServerName)
		}
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: cfg.RootCAs, DNSName: defaultAPIAudience}); err != nil {
			t.Fatalf("service certificate not trusted: %v", err)
		}
	}
	t.Run("no live service-DNS bundle fails closed", func(t *testing.T) {
		client := &ateClient{opts: base, kube: fake.NewSimpleClientset()}
		if _, err := client.serverTLSConfig(context.Background()); err == nil {
			t.Fatal("expected missing bundle error")
		}
	})
	t.Run("wrong signer and canary bundles are ignored", func(t *testing.T) {
		wrongSigner := liveServiceBundle(ca)
		wrongSigner.Spec.SignerName = "other.example/identity"
		canary := liveServiceBundle(ca)
		canary.Name = "servicedns.podcert.ate.dev:identity:canary-bundle"
		canary.Labels["podcert.ate.dev/canarying"] = "canary"
		client := &ateClient{opts: base, kube: fake.NewSimpleClientset(wrongSigner, canary)}
		if _, err := client.serverTLSConfig(context.Background()); err == nil {
			t.Fatal("expected no live bundle for the service-DNS signer")
		}
	})
	t.Run("malformed live bundle fails closed", func(t *testing.T) {
		client := &ateClient{opts: base, kube: fake.NewSimpleClientset(liveServiceBundle([]byte("not PEM")))}
		if _, err := client.serverTLSConfig(context.Background()); err == nil || !strings.Contains(err.Error(), "contains no valid certificates") {
			t.Fatalf("malformed live bundle error = %v", err)
		}
	})
	t.Run("forbidden v1 does not fall back to v1beta1", func(t *testing.T) {
		kube := fake.NewSimpleClientset()
		var betaCalls atomic.Int32
		kube.PrependReactor("list", "clustertrustbundles", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetResource().Version == "v1" {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "certificates.k8s.io", Resource: "clustertrustbundles"}, "", fmt.Errorf("rbac denied"))
			}
			betaCalls.Add(1)
			return false, nil, nil
		})
		_, err := (&ateClient{opts: base, kube: kube}).serverTLSConfig(context.Background())
		if !apierrors.IsForbidden(err) || betaCalls.Load() != 0 {
			t.Fatalf("v1 RBAC failure = %v, v1beta1 calls = %d", err, betaCalls.Load())
		}
	})
	t.Run("v1beta1 bundle supports older clusters", func(t *testing.T) {
		bundle := liveServiceBundle(ca)
		beta := &certsv1beta1.ClusterTrustBundle{
			ObjectMeta: bundle.ObjectMeta,
			Spec:       certsv1beta1.ClusterTrustBundleSpec{SignerName: bundle.Spec.SignerName, TrustBundle: bundle.Spec.TrustBundle},
		}
		kube := fake.NewSimpleClientset(beta)
		kube.PrependReactor("list", "clustertrustbundles", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetResource().Version == "v1" {
				return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "certificates.k8s.io", Resource: "clustertrustbundles"}, "")
			}
			return false, nil, nil
		})
		cfg, err := (&ateClient{opts: base, kube: kube}).serverTLSConfig(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		verify(t, cfg)
	})
	t.Run("administrator-mounted CA", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "ate-ca.pem")
		if err := os.WriteFile(path, ca, 0600); err != nil {
			t.Fatal(err)
		}
		custom := base
		custom.APICAFile = path
		cfg, err := (&ateClient{opts: custom, kube: fake.NewSimpleClientset()}).serverTLSConfig(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		verify(t, cfg)
	})
	t.Run("missing mounted CA", func(t *testing.T) {
		custom := base
		custom.APICAFile = filepath.Join(t.TempDir(), "missing.pem")
		if _, err := (&ateClient{opts: custom}).serverTLSConfig(context.Background()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("missing CA file error = %v", err)
		}
	})
	t.Run("unreadable mounted CA", func(t *testing.T) {
		custom := base
		custom.APICAFile = t.TempDir() // a directory cannot be read as a PEM file
		if _, err := (&ateClient{opts: custom}).serverTLSConfig(context.Background()); err == nil || !strings.Contains(err.Error(), "read ate-api CA file") {
			t.Fatalf("unreadable CA file error = %v", err)
		}
	})
	t.Run("invalid mounted CA", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "invalid.pem")
		if err := os.WriteFile(path, []byte("not PEM"), 0600); err != nil {
			t.Fatal(err)
		}
		custom := base
		custom.APICAFile = path
		if _, err := (&ateClient{opts: custom}).serverTLSConfig(context.Background()); err == nil || !strings.Contains(err.Error(), "contains no valid certificates") {
			t.Fatalf("invalid CA file error = %v", err)
		}
	})
	t.Run("oversized mounted CA", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "oversized.pem")
		if err := os.WriteFile(path, bytes.Repeat([]byte("x"), maxCAFileBytes+1), 0600); err != nil {
			t.Fatal(err)
		}
		custom := base
		custom.APICAFile = path
		if _, err := (&ateClient{opts: custom}).serverTLSConfig(context.Background()); err == nil || !strings.Contains(err.Error(), "exceeds") {
			t.Fatalf("oversized CA file error = %v", err)
		}
	})
}
