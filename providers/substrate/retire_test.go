package substrate

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	ateapipb "github.com/jackfrancis/agent-execution-interface/providers/substrate/internal/ateapipb"
)

// blockingControlServer holds CreateAtespace until release closes, so a test can
// keep an ate-api call in flight.
type blockingControlServer struct {
	ateapipb.UnimplementedControlServer
	entered chan struct{}
	release chan struct{}
}

func (s *blockingControlServer) CreateAtespace(_ context.Context, req *ateapipb.CreateAtespaceRequest) (*ateapipb.Atespace, error) {
	s.entered <- struct{}{}
	<-s.release
	return req.GetAtespace(), nil
}

// retirableClient returns an ateClient that dials srv over bufconn through its own
// dial seam (so it owns, and can close, each connection) and records every
// connection it opens.
func retirableClient(t *testing.T, srv ateapipb.ControlServer) (*ateClient, func() []*grpc.ClientConn) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	ateapipb.RegisterControlServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	var mu sync.Mutex
	var conns []*grpc.ClientConn
	a := &ateClient{dial: func(context.Context) (*grpc.ClientConn, error) {
		conn, err := grpc.NewClient("passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
		return conn, err
	}}
	return a, func() []*grpc.ClientConn {
		mu.Lock()
		defer mu.Unlock()
		return append([]*grpc.ClientConn(nil), conns...)
	}
}

func shutdown(c *grpc.ClientConn) bool { return c.GetState() == connectivity.Shutdown }

// Closing a retired client never cuts off a call in flight: the connection is
// closed when that call finishes, not before.
func TestAteClientCloseWaitsForCallsInFlight(t *testing.T) {
	srv := &blockingControlServer{entered: make(chan struct{}, 1), release: make(chan struct{})}
	a, conns := retirableClient(t, srv)

	errc := make(chan error, 1)
	go func() { errc <- a.EnsureAtespace(context.Background(), "aei") }()
	<-srv.entered
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if c := conns(); len(c) != 1 || shutdown(c[0]) {
		t.Fatal("Close shut the connection down under a call in flight")
	}
	close(srv.release)
	if err := <-errc; err != nil {
		t.Fatalf("call in flight across Close failed: %v", err)
	}
	if c := conns(); !shutdown(c[0]) {
		t.Fatalf("retired connection still open after its last call (state %v)", c[0].GetState())
	}
}

// An idle client closes its connection at once; a call made after Close (a run
// already under way on the retired launcher) still works, on a connection of its
// own that is closed again when the call is done.
func TestAteClientCloseIdleAndLateCall(t *testing.T) {
	a, conns := retirableClient(t, &fakeControlServer{})
	if err := a.EnsureAtespace(context.Background(), "aei"); err != nil {
		t.Fatal(err)
	}
	if c := conns(); len(c) != 1 || shutdown(c[0]) {
		t.Fatal("a live client closed its connection")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if c := conns(); !shutdown(c[0]) {
		t.Fatal("Close left an idle connection open")
	}

	if err := a.EnsureAtespace(context.Background(), "aei"); err != nil {
		t.Fatalf("call after Close: %v", err)
	}
	c := conns()
	if len(c) != 2 || !shutdown(c[1]) {
		t.Fatalf("call after Close: %d connections, last shut down %v; want a second connection, closed when done", len(c), len(c) == 2 && shutdown(c[1]))
	}
}

// A live (not retired) client keeps one connection across calls.
func TestAteClientReusesConnectionUntilClosed(t *testing.T) {
	a, conns := retirableClient(t, &fakeControlServer{})
	for range 3 {
		if err := a.EnsureAtespace(context.Background(), "aei"); err != nil {
			t.Fatal(err)
		}
	}
	if c := conns(); len(c) != 1 || shutdown(c[0]) {
		t.Fatalf("live client: %d connections; want one, still open", len(c))
	}
	t.Cleanup(func() { _ = a.Close() })
}

// Launcher.Close retires its ate-api client.
func TestLauncherCloseRetiresActorClient(t *testing.T) {
	a, conns := retirableClient(t, &fakeControlServer{})
	l := &Launcher{actors: a}
	if err := a.EnsureAtespace(context.Background(), "aei"); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for !shutdown(conns()[0]) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !shutdown(conns()[0]) {
		t.Fatal("Launcher.Close left the ate-api connection open")
	}
}
