package substrate

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// fakeEnsurer records the ate-api calls the provider would make (atespace/actor
// creation), standing in for the gRPC client.
type fakeEnsurer struct {
	atespaces []string
	actors    []string
}

func (f *fakeEnsurer) EnsureAtespace(_ context.Context, name string) error {
	f.atespaces = append(f.atespaces, name)
	return nil
}

func (f *fakeEnsurer) EnsureActor(_ context.Context, atespace, name, templateNS, templateName string) error {
	f.actors = append(f.actors, fmt.Sprintf("%s/%s<-%s/%s", atespace, name, templateNS, templateName))
	return nil
}

func (f *fakeEnsurer) VerifyActor(_ context.Context, _, _, _, _ string) error { return nil }

func fakeDyn() *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			actorTemplateGVR: "ActorTemplateList",
			workerPoolGVR:    "WorkerPoolList",
		})
}

// TestActorTemplateComposition: the composed ActorTemplate carries the digest image
// running the serve loop on :80 with a /readyz probe, plus the CRD-required
// pauseImage + snapshotsConfig.location, and it selects its WorkerPool by label.
func TestActorTemplateComposition(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control"}})

	u, err := opts.actorTemplate("gofer", "reg/gofer@sha256:abc", []string{"/runtime"})
	if err != nil {
		t.Fatalf("actorTemplate: %v", err)
	}
	if u.GetAPIVersion() != "ate.dev/v1alpha1" || u.GetKind() != "ActorTemplate" {
		t.Fatalf("gvk = %s/%s", u.GetAPIVersion(), u.GetKind())
	}
	if u.GetName() != "gofer" || u.GetNamespace() != defaultTemplateNamespace {
		t.Fatalf("meta = %s/%s", u.GetNamespace(), u.GetName())
	}
	if loc, _, _ := unstructured.NestedString(u.Object, "spec", "snapshotsConfig", "location"); loc != "gs://bucket/aei/gofer/" {
		t.Errorf("snapshot location = %q, want per-actor gs://bucket/aei/gofer/", loc)
	}
	if pause, _, _ := unstructured.NestedString(u.Object, "spec", "pauseImage"); pause != defaultPauseImage {
		t.Errorf("pauseImage = %q", pause)
	}
	if sc, _, _ := unstructured.NestedString(u.Object, "spec", "sandboxClass"); sc != "gvisor" {
		t.Errorf("sandboxClass = %q, want gvisor", sc)
	}
	// The selector key must be the platform's worker-pod label (ate.dev/worker-pool),
	// not AEI's own domain, or the scheduler finds no eligible worker ("no free workers").
	if lbl, _, _ := unstructured.NestedString(u.Object, "spec", "workerSelector", "matchLabels", "ate.dev/worker-pool"); lbl != defaultWorkerPool {
		t.Errorf("workerSelector[ate.dev/worker-pool] = %q, want %q", lbl, defaultWorkerPool)
	}
	containers, _, _ := unstructured.NestedSlice(u.Object, "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("containers = %d, want 1", len(containers))
	}
	c := containers[0].(map[string]any)
	if c["image"] != "reg/gofer@sha256:abc" {
		t.Errorf("image = %v", c["image"])
	}
	if cmd, _, _ := unstructured.NestedStringSlice(c, "command"); len(cmd) != 1 || cmd[0] != "/runtime" {
		t.Errorf("command = %v, want [/runtime] (the image entrypoint the resolver returns)", cmd)
	}
	env := c["env"].([]any)[0].(map[string]any)
	if env["name"] != "AEI_SERVE_ADDR" || env["value"] != ":80" {
		t.Errorf("env = %v", env)
	}
	if got := actorEnvValue(c, aei.EnvActorHost); got != "gofer."+defaultAtespace+"."+defaultDNSSuffix {
		t.Errorf("trusted actor host = %q", got)
	}
	if got := actorEnvValue(c, aei.EnvControlURL); got != "http://control" {
		t.Errorf("trusted control URL = %q", got)
	}
	port, _, _ := unstructured.NestedInt64(c, "readyz", "httpGet", "port")
	if port != 80 {
		t.Errorf("readyz port = %d, want 80", port)
	}
}

// TestActorTemplateRequiresDigest: a tag image is rejected (a tag invalidates the
// golden snapshot; the ate CRD requires a pinned image).
func TestActorTemplateRequiresDigest(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"snapshotLocation": "gs://b/", "controlURL": "http://control"}})
	if _, err := opts.actorTemplate("gofer", "reg/gofer:dev", []string{"/runtime"}); err == nil {
		t.Fatal("want error for a non-digest image, got nil")
	}
}

// TestWorkerPoolMatchesSelector pins the scheduling invariant: ate-api gives a Worker
// the labels of its WorkerPool's OWN metadata (not the pod's), so the WorkerPool
// metadata must carry every label the ActorTemplate's workerSelector matches — else
// dispatch gets "no free workers available". Guards the regression where the selector
// and the pool's label drifted apart.
func TestWorkerPoolMatchesSelector(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"snapshotLocation": "gs://b/", "ateomImage": "ko://ateom@sha256:d", "controlURL": "http://control",
	}})
	at, err := opts.actorTemplate("gofer", "reg/gofer@sha256:abc", []string{"/runtime"})
	if err != nil {
		t.Fatalf("actorTemplate: %v", err)
	}
	sel, _, _ := unstructured.NestedStringMap(at.Object, "spec", "workerSelector", "matchLabels")
	if len(sel) == 0 {
		t.Fatal("workerSelector has no matchLabels")
	}
	poolLabels, _, _ := unstructured.NestedStringMap(opts.workerPool().Object, "metadata", "labels")
	for k, v := range sel {
		if poolLabels[k] != v {
			t.Errorf("WorkerPool metadata %q=%q does not satisfy the ActorTemplate workerSelector %q=%q (ate matches the selector against the pool's own labels)", k, poolLabels[k], k, v)
		}
	}
}

// TestActorTemplateOverloadControls: the optional overload knobs appear only when set —
// AEI_MAX_CONCURRENT_RUNS on the ActorTemplate container (the serve-loop cap) and the
// resource ceiling on the WorkerPool pod template (ate has no ActorTemplate container
// resources field) — and are absent by default.
func TestActorTemplateOverloadControls(t *testing.T) {
	// Default: trusted actor config, no cap env, no container resources or pool template.
	defOpts := optionsFromConfig(aei.Config{Params: map[string]string{"snapshotLocation": "gs://b/", "controlURL": "http://control"}})
	def, err := defOpts.actorTemplate("gofer", "reg/gofer@sha256:abc", []string{"/runtime"})
	if err != nil {
		t.Fatalf("actorTemplate: %v", err)
	}
	dc := mustContainer(t, def)
	if env := dc["env"].([]any); len(env) != 3 {
		t.Errorf("default env = %d entries, want 3 (serve address, actor host, control URL)", len(env))
	}
	if _, ok := dc["resources"]; ok {
		t.Error("default container must not set resources")
	}
	if _, found, _ := unstructured.NestedMap(defOpts.workerPool().Object, "spec", "template"); found {
		t.Error("default WorkerPool must not set a pod template")
	}

	// Configured: the cap rides the actor env; the limits ride the WorkerPool pod template.
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"snapshotLocation":  "gs://b/",
		"controlURL":        "http://control",
		"brokerURL":         "http://broker",
		"maxConcurrentRuns": "8",
		"actorCPU":          "500m",
		"actorMemory":       "512Mi",
	}})
	at, err := opts.actorTemplate("gofer", "reg/gofer@sha256:abc", []string{"/runtime"})
	if err != nil {
		t.Fatalf("actorTemplate: %v", err)
	}
	c := mustContainer(t, at)
	if got := actorEnvValue(c, "AEI_MAX_CONCURRENT_RUNS"); got != "8" {
		t.Errorf("AEI_MAX_CONCURRENT_RUNS = %q, want 8", got)
	}
	if got := actorEnvValue(c, aei.EnvBrokerURL); got != "http://broker" {
		t.Errorf("trusted broker URL = %q", got)
	}
	if _, ok := c["resources"]; ok {
		t.Error("resources must not be on the ActorTemplate container (ate has no such field)")
	}
	wp := opts.workerPool().Object
	if cpu, _, _ := unstructured.NestedString(wp, "spec", "template", "resources", "limits", "cpu"); cpu != "500m" {
		t.Errorf("WorkerPool template cpu limit = %q, want 500m", cpu)
	}
	if mem, _, _ := unstructured.NestedString(wp, "spec", "template", "resources", "limits", "memory"); mem != "512Mi" {
		t.Errorf("WorkerPool template memory limit = %q, want 512Mi", mem)
	}
}

func mustContainer(t *testing.T, u *unstructured.Unstructured) map[string]any {
	t.Helper()
	containers, _, _ := unstructured.NestedSlice(u.Object, "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("containers = %d, want 1", len(containers))
	}
	return containers[0].(map[string]any)
}

func actorEnvValue(c map[string]any, name string) string {
	for _, e := range c["env"].([]any) {
		m := e.(map[string]any)
		if m["name"] == name {
			v, _ := m["value"].(string)
			return v
		}
	}
	return ""
}

// fakeResolver is a stand-in entrypoint resolver: it returns a fixed command without
// touching a registry, recording the images it was asked to resolve.
type fakeResolver struct {
	cmd    []string
	images []string
}

func (f *fakeResolver) resolve(_ context.Context, image string) ([]string, error) {
	f.images = append(f.images, image)
	return f.cmd, nil
}

// TestEnsureCreatesTemplatePoolAndActor: a first dispatch materializes the
// WorkerPool + ActorTemplate (via the dynamic client) and the atespace + actor (via
// the ensurer), and a second dispatch for the same actor is a no-op (once-cached).
func TestEnsureCreatesTemplatePoolAndActor(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"actor":            "{app}",
		"snapshotLocation": "gs://bucket/aei/",
		"controlURL":       "http://control",
		"ateomImage":       "ko://ateom@sha256:deadbeef",
	}})
	l := New(&http.Client{}, opts)
	dyn := fakeDyn()
	l.dyn = dyn
	ens := &fakeEnsurer{}
	l.actors = ens
	l.entry = &fakeResolver{cmd: []string{"/runtime"}}

	spec := aei.RunSpec{App: "gofer", ID: "run-1", Image: "reg/gofer@sha256:abc"}
	if err := l.ensure(context.Background(), spec); err != nil {
		t.Fatalf("ensure: %v", err)
	}

	at, err := dyn.Resource(actorTemplateGVR).Namespace(defaultTemplateNamespace).Get(context.Background(), "gofer", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("ActorTemplate not created: %v", err)
	}
	cs, _, _ := unstructured.NestedSlice(at.Object, "spec", "containers")
	if len(cs) != 1 {
		t.Fatalf("ActorTemplate containers = %d, want 1", len(cs))
	}
	if cmd, _, _ := unstructured.NestedStringSlice(cs[0].(map[string]any), "command"); len(cmd) != 1 || cmd[0] != "/runtime" {
		t.Errorf("ActorTemplate command = %v, want [/runtime] (resolved from the image)", cmd)
	}
	if _, err := dyn.Resource(workerPoolGVR).Namespace(defaultTemplateNamespace).Get(context.Background(), defaultWorkerPool, metav1.GetOptions{}); err != nil {
		t.Errorf("WorkerPool not created: %v", err)
	}
	if len(ens.atespaces) != 1 || ens.atespaces[0] != "aei" {
		t.Errorf("atespaces = %v, want [aei]", ens.atespaces)
	}
	want := "aei/gofer<-aei-actors/gofer"
	if len(ens.actors) != 1 || ens.actors[0] != want {
		t.Errorf("actors = %v, want [%s]", ens.actors, want)
	}

	// Second ensure for the same actor identity is a no-op.
	ens.atespaces, ens.actors = nil, nil
	if err := l.ensure(context.Background(), spec); err != nil {
		t.Fatalf("ensure (2nd): %v", err)
	}
	if len(ens.atespaces) != 0 || len(ens.actors) != 0 {
		t.Errorf("2nd ensure re-provisioned: atespaces=%v actors=%v", ens.atespaces, ens.actors)
	}
	fresh := New(&http.Client{}, opts)
	fresh.dyn, fresh.actors, fresh.entry = dyn, ens, &fakeResolver{cmd: []string{"/runtime"}}
	if err := fresh.ensure(context.Background(), spec); err != nil {
		t.Fatalf("existing authenticated template must remain usable after a restart: %v", err)
	}
}

func TestEnsureRejectsLegacyActorTemplate(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"actor": "{app}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control",
	}})
	spec := aei.RunSpec{App: "gofer", Image: "reg/gofer@sha256:abc"}
	tmpl, err := opts.actorTemplate("gofer", spec.Image, []string{"/runtime"})
	if err != nil {
		t.Fatal(err)
	}
	containers, _, _ := unstructured.NestedSlice(tmpl.Object, "spec", "containers")
	containers[0].(map[string]any)["env"] = []any{map[string]any{"name": "AEI_SERVE_ADDR", "value": serveAddr}}
	if err := unstructured.SetNestedSlice(tmpl.Object, containers, "spec", "containers"); err != nil {
		t.Fatal(err)
	}
	dyn := fakeDyn()
	if _, err := dyn.Resource(actorTemplateGVR).Namespace(defaultTemplateNamespace).Create(context.Background(), tmpl, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	l := New(&http.Client{}, opts)
	l.dyn, l.actors, l.entry = dyn, &fakeEnsurer{}, &fakeResolver{cmd: []string{"/runtime"}}
	if err := l.ensure(context.Background(), spec); err == nil {
		t.Fatal("legacy template without a trusted actor host and broker was reused")
	}
}

func TestEnsureIsolatesSameNamedApps(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"actor": "{app}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control",
	}})
	l := New(&http.Client{}, opts)
	dyn := fakeDyn()
	l.dyn = dyn
	ens := &fakeEnsurer{}
	l.actors = ens
	l.entry = &fakeResolver{cmd: []string{"/runtime"}}
	first := aei.RunSpec{App: "gofer", AppNamespace: "team-a", Image: "reg/gofer-a@sha256:abc"}
	second := aei.RunSpec{App: "gofer", AppNamespace: "team-b", Image: "reg/gofer-b@sha256:def"}
	for _, spec := range []aei.RunSpec{first, second} {
		if err := l.ensure(context.Background(), spec); err != nil {
			t.Fatalf("ensure %s: %v", spec.AppNamespace, err)
		}
		actor, _ := opts.resolveActor(spec)
		tmpl, err := dyn.Resource(actorTemplateGVR).Namespace(defaultTemplateNamespace).Get(context.Background(), actor, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("ActorTemplate for %s: %v", spec.AppNamespace, err)
		}
		if tmpl.GetLabels()[ownerNamespaceKey] != spec.AppNamespace || tmpl.GetAnnotations()[ownerAppAnnotation] != spec.App {
			t.Fatalf("template owner for %s = labels %v, annotations %v", spec.AppNamespace, tmpl.GetLabels(), tmpl.GetAnnotations())
		}
		containers, _, _ := unstructured.NestedSlice(tmpl.Object, "spec", "containers")
		if containers[0].(map[string]any)["image"] != spec.Image {
			t.Fatalf("template image for %s = %v", spec.AppNamespace, containers[0])
		}
	}
	if len(ens.actors) != 2 || ens.actors[0] == ens.actors[1] {
		t.Fatalf("two tenants resolved to the same actor: %v", ens.actors)
	}
	if err := l.ensure(context.Background(), first); err != nil || len(ens.actors) != 2 {
		t.Fatalf("re-ensure changed an existing actor: err=%v, actors=%v", err, ens.actors)
	}
	fresh := New(&http.Client{}, opts)
	fresh.dyn, fresh.actors, fresh.entry = dyn, ens, &fakeResolver{cmd: []string{"/runtime"}}
	if err := fresh.ensure(context.Background(), first); err != nil {
		t.Fatalf("existing template for the same tenant must be reusable after a restart: %v", err)
	}
	changedImage := first
	changedImage.Image = "reg/new@sha256:123"
	if err := l.ensure(context.Background(), changedImage); err == nil {
		t.Fatal("cached actor accepted a different runtime image")
	}
}

// TestWarmRefusesOwnerlessSession: eager provisioning applies the same owner check
// as Dispatch, so a session with no owner under a {session} class creates no
// atespace, actor, template or worker pool. An owned session still provisions.
func TestWarmRefusesOwnerlessSession(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"actor": "{session}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control",
	}})
	l := New(&http.Client{}, opts)
	dyn, ens := fakeDyn(), &fakeEnsurer{}
	l.dyn, l.actors, l.entry = dyn, ens, &fakeResolver{cmd: []string{"/runtime"}}

	ownerless := aei.RunSpec{ID: "warm-ownerless", Session: "thread", Image: "reg/gofer@sha256:abc"}
	if err := l.Warm(context.Background(), ownerless); err == nil || !strings.Contains(err.Error(), "owner") {
		t.Fatalf("warm of an ownerless session = %v, want an owner refusal", err)
	}
	if len(ens.atespaces) != 0 || len(ens.actors) != 0 || len(dyn.Actions()) != 0 {
		t.Fatalf("refused warm provisioned: atespaces=%v actors=%v k8s actions=%d", ens.atespaces, ens.actors, len(dyn.Actions()))
	}

	owned := ownerless
	owned.Identity.Subject = "alice"
	if err := l.Warm(context.Background(), owned); err != nil || len(ens.actors) != 1 {
		t.Fatalf("warm of an owned session: err=%v actors=%v", err, ens.actors)
	}
}

func TestDispatchRejectsDifferentImageAfterWarm(t *testing.T) {
	var sent atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sent.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer router.Close()
	opts := optionsFromConfig(aei.Config{Params: map[string]string{
		"actor": "{app}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control", "routerURL": router.URL,
	}})
	l := New(&http.Client{}, opts)
	l.dyn, l.actors, l.entry = fakeDyn(), &fakeEnsurer{}, &fakeResolver{cmd: []string{"/runtime"}}
	first := aei.RunSpec{ID: "run-a", App: "gofer", AppNamespace: "team-a", Image: "reg/gofer@sha256:aaa"}
	if err := l.Warm(context.Background(), first); err != nil {
		t.Fatalf("warm: %v", err)
	}
	second := first
	second.ID, second.Image = "run-b", "reg/gofer@sha256:bbb"
	if _, err := l.Dispatch(context.Background(), second, aei.Credential{Kind: aei.Ticket, Value: "ticket"}); err == nil || !strings.Contains(err.Error(), "different image") {
		t.Fatalf("dispatch with a different image was not rejected: %v", err)
	}
	if sent.Load() != 0 {
		t.Fatalf("changed image reached the router %d times", sent.Load())
	}
}

func TestEnsureRejectsConflictingActorTemplate(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control"}})
	spec := aei.RunSpec{App: "gofer", AppNamespace: "team-a", Image: "reg/gofer@sha256:abc"}
	set := func(t *testing.T, tmpl *unstructured.Unstructured, value any, path ...string) {
		t.Helper()
		if err := unstructured.SetNestedField(tmpl.Object, value, path...); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, want string
		edit       func(*testing.T, *unstructured.Unstructured)
	}{
		{"wrong namespace owner", "owner", func(_ *testing.T, tmpl *unstructured.Unstructured) {
			labels := tmpl.GetLabels()
			labels[ownerNamespaceKey] = "team-b"
			tmpl.SetLabels(labels)
		}},
		{"wrong app owner", "app owner", func(_ *testing.T, tmpl *unstructured.Unstructured) {
			annotations := tmpl.GetAnnotations()
			annotations[ownerAppAnnotation] = "other"
			tmpl.SetAnnotations(annotations)
		}},
		{"wrong image", "image", func(t *testing.T, tmpl *unstructured.Unstructured) {
			editTemplateContainer(t, tmpl, func(c map[string]any) { c["image"] = "reg/other@sha256:def" })
		}},
		{"wrong sandbox", "sandboxClass", func(t *testing.T, tmpl *unstructured.Unstructured) {
			set(t, tmpl, "microvm", "spec", "sandboxClass")
		}},
		{"wrong pause image", "pauseImage", func(t *testing.T, tmpl *unstructured.Unstructured) {
			set(t, tmpl, "reg/other-pause@sha256:def", "spec", "pauseImage")
		}},
		{"wrong snapshot location", "snapshotsConfig.location", func(t *testing.T, tmpl *unstructured.Unstructured) {
			set(t, tmpl, "gs://other/snapshot/", "spec", "snapshotsConfig", "location")
		}},
		{"wrong pause snapshot mode", "snapshotsConfig", func(t *testing.T, tmpl *unstructured.Unstructured) {
			set(t, tmpl, "Data", "spec", "snapshotsConfig", "onPause")
		}},
		{"wrong commit snapshot mode", "snapshotsConfig", func(t *testing.T, tmpl *unstructured.Unstructured) {
			set(t, tmpl, "Data", "spec", "snapshotsConfig", "onCommit")
		}},
		{"wrong worker pool", "workerSelector", func(t *testing.T, tmpl *unstructured.Unstructured) {
			set(t, tmpl, "other-pool", "spec", "workerSelector", "matchLabels", workerPoolLabel)
		}},
		{"wrong command", "command", func(t *testing.T, tmpl *unstructured.Unstructured) {
			editTemplateContainer(t, tmpl, func(c map[string]any) { c["command"] = []any{"/other"} })
		}},
		{"wrong readyz path", "readyz", func(t *testing.T, tmpl *unstructured.Unstructured) {
			editTemplateContainer(t, tmpl, func(c map[string]any) {
				c["readyz"].(map[string]any)["httpGet"].(map[string]any)["path"] = "/healthz"
			})
		}},
		{"wrong serve address", "container environment", func(t *testing.T, tmpl *unstructured.Unstructured) {
			editTemplateContainer(t, tmpl, func(c map[string]any) {
				for _, entry := range c["env"].([]any) {
					e := entry.(map[string]any)
					if e["name"] == "AEI_SERVE_ADDR" {
						e["value"] = ":81"
						return
					}
				}
				t.Fatal("template has no AEI_SERVE_ADDR")
			})
		}},
		{"stale concurrency cap", "container environment", func(t *testing.T, tmpl *unstructured.Unstructured) {
			editTemplateContainer(t, tmpl, func(c map[string]any) {
				c["env"] = append(c["env"].([]any), map[string]any{"name": "AEI_MAX_CONCURRENT_RUNS", "value": "99"})
			})
		}},
		{"unexpected proxy", "container environment", func(t *testing.T, tmpl *unstructured.Unstructured) {
			editTemplateContainer(t, tmpl, func(c map[string]any) {
				c["env"] = append(c["env"].([]any), map[string]any{"name": "HTTPS_PROXY", "value": "http://proxy.example"})
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actor, _ := opts.resolveActor(spec)
			tmpl, err := opts.actorTemplate(actor, spec.Image, []string{"/runtime"})
			if err != nil {
				t.Fatal(err)
			}
			labels := tmpl.GetLabels()
			labels[ownerNamespaceKey] = spec.AppNamespace
			tmpl.SetLabels(labels)
			tmpl.SetAnnotations(map[string]string{ownerAppAnnotation: spec.App})
			tc.edit(t, tmpl)
			dyn := fakeDyn()
			if _, err := dyn.Resource(actorTemplateGVR).Namespace(defaultTemplateNamespace).Create(context.Background(), tmpl, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			ens := &fakeEnsurer{}
			l := New(&http.Client{}, opts)
			l.dyn, l.actors, l.entry = dyn, ens, &fakeResolver{cmd: []string{"/runtime"}}
			if err := l.ensure(context.Background(), spec); err == nil || !strings.Contains(err.Error(), tc.want) || len(ens.actors) != 0 || len(ens.atespaces) != 0 {
				t.Fatalf("conflicting template admitted: err=%v, atespaces=%v, actors=%v", err, ens.atespaces, ens.actors)
			}
		})
	}
}

func editTemplateContainer(t *testing.T, tmpl *unstructured.Unstructured, edit func(map[string]any)) {
	t.Helper()
	containers, found, err := unstructured.NestedSlice(tmpl.Object, "spec", "containers")
	if err != nil || !found || len(containers) != 1 {
		t.Fatalf("template containers = %v, found %v, err %v", containers, found, err)
	}
	c, ok := containers[0].(map[string]any)
	if !ok {
		t.Fatalf("template container has type %T", containers[0])
	}
	edit(c)
	if err := unstructured.SetNestedSlice(tmpl.Object, containers, "spec", "containers"); err != nil {
		t.Fatal(err)
	}
}

func TestEnsureLiteralActorSharedWithinNamespace(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "shared", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control"}})
	first := aei.RunSpec{AppNamespace: "team-a", App: "first", Image: "reg/shared@sha256:abc"}
	second := aei.RunSpec{AppNamespace: "team-a", App: "second", Image: first.Image}
	l := New(&http.Client{}, opts)
	dyn := fakeDyn()
	ens := &fakeEnsurer{}
	l.dyn, l.actors, l.entry = dyn, ens, &fakeResolver{cmd: []string{"/runtime"}}
	for _, spec := range []aei.RunSpec{first, second} {
		if err := l.ensure(context.Background(), spec); err != nil {
			t.Fatalf("shared actor for %s: %v", spec.App, err)
		}
	}
	if len(ens.actors) != 1 {
		t.Fatalf("shared actor re-provisioned by warm cache: %v", ens.actors)
	}
	useStanding := second
	useStanding.Image = ""
	if err := l.ensure(context.Background(), useStanding); err != nil || len(ens.actors) != 1 {
		t.Fatalf("empty image must use the standing shared actor: err=%v, actors=%v", err, ens.actors)
	}
	actor, _ := opts.resolveActor(first)
	if other, _ := opts.resolveActor(second); actor != other {
		t.Fatalf("literal actor differs by app: %q, %q", actor, other)
	}
	tmpl, err := dyn.Resource(actorTemplateGVR).Namespace(defaultTemplateNamespace).Get(context.Background(), actor, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ownedByApp := tmpl.GetAnnotations()[ownerAppAnnotation]; ownedByApp {
		t.Fatalf("literal actor has an app owner: %v", tmpl.GetAnnotations())
	}
	fresh := New(&http.Client{}, opts)
	fresh.dyn, fresh.actors, fresh.entry = dyn, ens, &fakeResolver{cmd: []string{"/runtime"}}
	if err := fresh.ensure(context.Background(), second); err != nil {
		t.Fatalf("fresh launcher rejected a same-image shared actor: %v", err)
	}
}

func TestEnsureLongAppNameUsesAnnotation(t *testing.T) {
	longApp := strings.Repeat("a", 63) + ".b"
	if errs := validation.IsDNS1123Subdomain(longApp); len(errs) != 0 {
		t.Fatalf("app name %q is not valid: %v", longApp, errs)
	}
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control"}})
	spec := aei.RunSpec{AppNamespace: "team-a", App: longApp, Image: "reg/long@sha256:abc"}
	l := New(&http.Client{}, opts)
	dyn := fakeDyn()
	l.dyn, l.actors, l.entry = dyn, &fakeEnsurer{}, &fakeResolver{cmd: []string{"/runtime"}}
	if err := l.ensure(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	actor, _ := opts.resolveActor(spec)
	tmpl, err := dyn.Resource(actorTemplateGVR).Namespace(defaultTemplateNamespace).Get(context.Background(), actor, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := tmpl.GetAnnotations()[ownerAppAnnotation]; got != longApp {
		t.Fatalf("full app owner = %q, want %q", got, longApp)
	}
	for key, value := range tmpl.GetLabels() {
		if errs := validation.IsValidLabelValue(value); len(errs) != 0 {
			t.Fatalf("label %s=%q is invalid: %v", key, value, errs)
		}
	}
	fresh := New(&http.Client{}, opts)
	fresh.dyn, fresh.actors, fresh.entry = dyn, &fakeEnsurer{}, &fakeResolver{cmd: []string{"/runtime"}}
	if err := fresh.ensure(context.Background(), spec); err != nil {
		t.Fatalf("fresh launcher rejected the long app name: %v", err)
	}
}

func TestEnsureAppLessNamespacedActor(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}", "snapshotLocation": "gs://bucket/aei/", "controlURL": "http://control"}})
	spec := aei.RunSpec{AppNamespace: "team-a", Image: "reg/declarative@sha256:abc"}
	l := New(&http.Client{}, opts)
	dyn := fakeDyn()
	l.dyn, l.actors, l.entry = dyn, &fakeEnsurer{}, &fakeResolver{cmd: []string{"/runtime"}}
	if err := l.ensure(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	actor, _ := opts.resolveActor(spec)
	tmpl, err := dyn.Resource(actorTemplateGVR).Namespace(defaultTemplateNamespace).Get(context.Background(), actor, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if tmpl.GetLabels()[ownerNamespaceKey] != spec.AppNamespace || tmpl.GetAnnotations()[ownerAppAnnotation] != "" {
		t.Fatalf("app-less template ownership = labels %v, annotations %v", tmpl.GetLabels(), tmpl.GetAnnotations())
	}
	fresh := New(&http.Client{}, opts)
	fresh.dyn, fresh.actors, fresh.entry = dyn, &fakeEnsurer{}, &fakeResolver{cmd: []string{"/runtime"}}
	if err := fresh.ensure(context.Background(), spec); err != nil {
		t.Fatalf("fresh launcher rejected an app-less namespaced actor: %v", err)
	}
}

// TestEnsureSkippedWithoutSnapshotLocation: with no snapshotLocation AEI cannot
// create the ActorTemplate, so it must NOT create the atespace/actor either (which
// would reference a missing template) — it provisions the whole chain or nothing.
func TestEnsureSkippedWithoutSnapshotLocation(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}"}}) // no snapshotLocation
	l := New(&http.Client{}, opts)
	dyn := fakeDyn()
	l.dyn = dyn
	ens := &fakeEnsurer{}
	l.actors = ens

	if err := l.ensure(context.Background(), aei.RunSpec{App: "gofer", Image: "reg/gofer@sha256:abc"}); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if len(ens.atespaces) != 0 || len(ens.actors) != 0 {
		t.Errorf("must not provision the actor without a template: atespaces=%v actors=%v", ens.atespaces, ens.actors)
	}
	if _, err := dyn.Resource(actorTemplateGVR).Namespace(defaultTemplateNamespace).Get(context.Background(), "gofer", metav1.GetOptions{}); err == nil {
		t.Error("must not create an ActorTemplate without snapshotLocation")
	}
}

// TestEnsureSkippedWithoutClient: with no dynamic client (outside a cluster) ensure
// is a no-op, so dispatch still proceeds against a pre-provisioned actor.
func TestEnsureSkippedWithoutClient(t *testing.T) {
	l := New(&http.Client{}, optionsFromConfig(aei.Config{}))
	if err := l.ensure(context.Background(), aei.RunSpec{App: "gofer", Image: "reg/gofer@sha256:abc"}); err != nil {
		t.Fatalf("ensure with nil client should be a no-op, got %v", err)
	}
}
