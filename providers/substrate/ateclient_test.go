package substrate

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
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

	ateapipb "github.com/jackfrancis/agent-execution-interface/providers/substrate/internal/ateapipb"
)

// fakeControlServer is an in-memory ate-api Control server for the client adapter
// tests: it records creations and can simulate an AlreadyExists.
type fakeControlServer struct {
	ateapipb.UnimplementedControlServer
	spaces  []string
	actors  []string
	already bool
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
	return a, nil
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
	srv := &fakeControlServer{already: true}
	a := dialFake(t, srv)

	if err := a.EnsureAtespace(context.Background(), "aei"); err != nil {
		t.Errorf("AlreadyExists atespace should be tolerated: %v", err)
	}
	if err := a.EnsureActor(context.Background(), "aei", "gofer", "aei-actors", "gofer"); err != nil {
		t.Errorf("AlreadyExists actor should be tolerated: %v", err)
	}
}

func serviceCertificate(t *testing.T) (tls.Certificate, []byte) {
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
		SerialNumber: big.NewInt(2), DNSNames: []string{defaultAPIAudience},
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
	serverCert, trustedCA := serviceCertificate(t)
	_, otherCA := serviceCertificate(t)
	for _, tc := range []struct {
		name       string
		ca         []byte
		serverName string
		tlsVersion uint16
		wantErr    bool
	}{
		{"trusted service DNS", trustedCA, defaultAPIAudience, tls.VersionTLS13, false},
		{"trusted TLS 1.2 server", trustedCA, defaultAPIAudience, tls.VersionTLS12, false},
		{"untrusted service DNS", otherCA, defaultAPIAudience, tls.VersionTLS13, true},
		{"wrong server name", trustedCA, "other.ate-system.svc", tls.VersionTLS13, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			server := &fakeControlServer{}
			gs := grpc.NewServer(
				grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tc.tlsVersion, MaxVersion: tc.tlsVersion})),
				grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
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
			tokenCalls := 0
			kube.PrependReactor("create", "serviceaccounts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "token" {
					return false, nil, nil
				}
				tokenCalls++
				return true, &authv1.TokenRequest{Status: authv1.TokenRequestStatus{Token: "test-token"}}, nil
			})
			client := &ateClient{opts: Options{
				APIEndpoint: listener.Addr().String(), APIAudience: defaultAPIAudience,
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
			if tc.wantErr {
				if err == nil || tokenCalls != 0 || len(server.spaces) != 0 {
					t.Fatalf("untrusted server: err=%v, tokens=%d, requests=%v", err, tokenCalls, server.spaces)
				}
				return
			}
			if err != nil || tokenCalls != 1 || len(server.spaces) != 1 || server.spaces[0] != "aei" {
				t.Fatalf("trusted server: err=%v, tokens=%d, requests=%v", err, tokenCalls, server.spaces)
			}
		})
	}
}

func TestAteClientTrustSources(t *testing.T) {
	cert, ca := serviceCertificate(t)
	base := Options{APIEndpoint: defaultAPIEndpoint, APIAudience: defaultAPIAudience}
	verify := func(t *testing.T, cfg *tls.Config) {
		t.Helper()
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: cfg.RootCAs, DNSName: cfg.ServerName}); err != nil {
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
}
