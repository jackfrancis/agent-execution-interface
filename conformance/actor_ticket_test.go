package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/aeiruntime"
	"github.com/jackfrancis/agent-execution-interface/control"
	"github.com/jackfrancis/agent-execution-interface/providers/substrate"
)

const actorChildKey = "AEI_CONFORMANCE_ACTOR_CHILD"

func TestActorTicketRuntimeHelper(t *testing.T) {
	if os.Getenv(actorChildKey) != "1" {
		return
	}
	aeiruntime.Main(os.Getenv, nil, func(_ context.Context, run *aeiruntime.Runtime) error {
		if got, want := run.Spec().RunID, os.Getenv("AEI_CONFORMANCE_RUN_ID"); got != want {
			return fmt.Errorf("actor run ID = %q, want %q", got, want)
		}
		return nil
	})
}

func TestActorTicketIssuerDispatchRuntime(t *testing.T) {
	plane := control.New(control.Config{Secret: []byte(strings.Repeat("test-key-", 4))})
	controlServer := httptest.NewServer(plane.Handler())
	defer controlServer.Close()

	spec := aei.RunSpec{ID: "run-actor-wire", App: "gofer", AppNamespace: "team-a", TaskRef: "worklist://item/1", Deadline: 5 * time.Second}
	opts := substrate.Options{
		Actor: "{app}", Atespace: "aei", DNSSuffix: "actors.example",
		ControlURL: controlServer.URL + "/aei/v1alpha1",
	}
	actorHost := substrate.New(nil, opts).TicketActorHost(spec)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	actorAddr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	actorURL := "http://" + actorAddr

	childCtx, stopChild := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopChild()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(childCtx, os.Args[0], "-test.run=^TestActorTicketRuntimeHelper$")
	cmd.Env = append(os.Environ(),
		actorChildKey+"=1", "AEI_CONFORMANCE_RUN_ID="+spec.ID,
		aeiruntime.EnvServeAddr+"="+actorAddr,
		aeiruntime.EnvActorHost+"="+actorHost,
		aeiruntime.EnvControlURL+"="+opts.ControlURL,
		aeiruntime.EnvBrokerURL+"=",
	)
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cmd.Process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("signal actor process: %v", err)
		}
		if err := cmd.Wait(); err != nil {
			t.Errorf("actor process: %v; stderr: %s", err, stderr.String())
		}
	}()

	client := &http.Client{Timeout: 200 * time.Millisecond}
	readyBy := time.Now().Add(5 * time.Second)
	for {
		resp, err := client.Get(actorURL + "/")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(readyBy) {
			t.Fatalf("actor did not become ready: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	target, err := url.Parse(actorURL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	var sent atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != actorHost {
			http.Error(w, "wrong actor host", http.StatusNotFound)
			return
		}
		sent.Add(1)
		proxy.ServeHTTP(w, r)
	}))
	defer router.Close()
	opts.RouterURL = router.URL
	launcher := substrate.New(&http.Client{}, opts)
	if got := launcher.TicketActorHost(spec); got != actorHost {
		t.Fatalf("ticket host = %q, router target = %q", got, actorHost)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	result, err := plane.Run(ctx, launcher, spec)
	if err != nil || result.Err != nil {
		t.Fatalf("actor run failed: result=%+v, err=%v", result, err)
	}
	if sent.Load() != 1 {
		t.Fatalf("router forwarded %d tasks, want one", sent.Load())
	}
}
