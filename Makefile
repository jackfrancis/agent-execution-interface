# AEI dev scaffolding, organized around the two real operational personas.
#
# CLUSTER ADMIN — stand up an AEI-functional cluster, generically (no app knowledge):
#     make dev-up          create/reuse a kind cluster; install the CRDs + controller;
#                          and provision the platform Ed25519 signing authority (all
#                          idempotent). This alone is a fully AEI-functional cluster.
#                          Add PROVIDERS=agent-sandbox,agent-substrate to also wire a
#                          default (trait-named) AgentProviderClass per substrate.
#     make agent-sandbox-enable / agent-substrate-enable
#                          enable the providers the cluster's substrates support (each
#                          substrate is installed with its OWN tooling; these apply
#                          only the AEI-side delta). The default k8s-job provider needs
#                          no external substrate, so `make e2e` works with zero prereqs.
#     make install-gvisor  install runsc + the 'gvisor' RuntimeClass on the nodes. A
#                          class with defaultIsolationClass: gvisor resolves to a pod
#                          runtimeClassName, so without this the pod-shaped providers
#                          REFUSE to dispatch (they never downgrade to the default
#                          runtime silently). Needed by the 'isolated' sample class.
#
# APP DEVELOPER — target an AEI-functional cluster with an app. The app brings only
# its own runtime image and CONSUMES AEI's public verify key; it feeds the platform
# nothing secret:
#     make public-key            read AEI's verify key to configure the app
#     make register-app APP_NS=<ns>   apply the app's AgentApp (its image + scopes)
#     make smoke                 dispatch a sample run and watch it Succeed
#
# DURABLE SUBSTRATE (agent-substrate) — the one substrate AEI must help provision
# (its actors are ate-api objects, not per-run pods). The whole prep is in `make`,
# in order, so it is reproducible:
#     make dev-up KIND_CLUSTER=<c>                    cluster + AEI (above)
#     make install-agent-substrate KIND_CLUSTER=<c>   clone/build/install the ate
#                          platform from source + stand up the local image registry.
#     make agent-substrate-enable KIND_CLUSTER=<c>    grant RBAC, create the actor
#                          namespace, point the controller at the in-cluster registry,
#                          build the ateom runtime image, and apply a CONFIGURED
#                          'durable' class (snapshotLocation + ateomImage). After this an
#                          app bound to the durable class dispatches with AEI
#                          materializing the WorkerPool + ActorTemplate + actor on the
#                          first run.
# SUBSTRATE_REGISTRY (localhost:5001) + SNAPSHOT_LOCATION (gs://ate-snapshots/) are
# the knobs. In a real (non-kind) deployment you set ateomImage + snapshotLocation on
# the class directly — no build step — see the sample class.
#
# KIND_CLUSTER selects the target cluster (env var or make arg); it defaults to your
# current kind context, else "aei".
#
# ANY OTHER CLUSTER (AKS, GKE, ... — what a CI job would run). Pass a kubeconfig file
# on the command line and the same targets act on that cluster instead of kind:
#     make push   IMG=<registry>/aei-manager:<tag> PLATFORM=linux/amd64
#     make deploy KUBECONFIG=<file> IMG=<registry>/aei-manager:<tag> PROVIDERS=k8s-job
#     make public-key KUBECONFIG=<file>          the verify key an app is configured with
#     make preflight  KUBECONFIG=<file>          before upgrading a running install: what
#                          the class policy would refuse (deploy runs it and stops on it);
#                          the full order is in docs/upgrading.md
# `deploy` installs the CRDs + controller, provisions the signing authority, and wires
# the PROVIDERS classes. AEI does not create, size or manage the cluster. The file's
# current context is used unless KUBE_CONTEXT names another. The kind-only targets
# (kind-up/down, load, dev-up, install-gvisor, install-agent-substrate,
# agent-substrate-enable) refuse to run against a kubeconfig.
#
# AN EXAMPLE OF SUCH A CLUSTER: AKS. Not part of AEI or of the standard; a
# convenience kept wholly in hack/aks/, as hack/kind/ is for the dev loop:
#     make create-aks      create/reuse a resource group, an AKS cluster (a system
#                          pool + a Kata pool for the 'isolated' class's
#                          kata-vm-isolation RuntimeClass) and an attached container
#                          registry; write a kubeconfig FILE; print the push/deploy
#                          commands above with the values filled in.
#                          The Kata pool is tainted for agent runs; the printed
#                          deploy command passes the taint as RUNTIME_TOLERATIONS.
#     make delete-aks      delete what create-aks made (it asks for
#                          AKS_CONFIRM_DELETE=<resource group> first).
# AKS_* variables size and name everything, and AKS_DRY_RUN=1 prints the Azure
# commands without running them; see hack/aks/aks.mk.

# PROVIDERS and PROVIDER are never exported, from this line on, before any $(shell):
# make passes command-line variables, expanded, into the environment of recipes
# (and GNU Make 4.4 also into parse-time shell calls), and expanding one runs the
# make functions it holds. They are read only as validated names (PROVIDER_LIST,
# PROVIDER_ONE, below), and sub-makes get those on their command lines.
unexport PROVIDERS PROVIDER
# Make still forwards a command-line assignment to every sub-make (in MAKEFLAGS),
# where it is a command-line variable again, exported and expanded. So every
# sub-make, of this Makefile or controller/'s, starts with CLEAR_PROVIDERS on its
# command line, which beats the forwarded value without expanding it; one that
# consumes the list sets the validated names after it, and the last one wins.
CLEAR_PROVIDERS := PROVIDERS= PROVIDER=
# That covers make's own sub-makes, not a helper script that runs make (or one an
# upstream script runs): they inherit MAKEFLAGS too. So a command-line PROVIDERS or
# PROVIDER may not hold a `$` at all, for any goal, checked here on the literal
# value, before any $(shell): with no `$`, no make anywhere can expand anything
# from it. (An environment value is never forwarded in MAKEFLAGS, and unexport
# keeps it out of every child's environment.)
PROVIDER_DOLLAR = $(and $(filter command line,$(origin $(1))),$(findstring $$,$(value $(1))))
$(foreach v,PROVIDERS PROVIDER,$(if $(call PROVIDER_DOLLAR,$(v)),$(error $(v) given on the command line may not contain '$$': name providers from k8s-job agent-sandbox agent-substrate)))

IMG           ?= localhost/aei-manager:dev
# Container engine for building the image: prefer docker, fall back to podman when
# docker is not installed (kind then uses its podman provider for load too).
ENGINE        ?= $(shell command -v docker >/dev/null 2>&1 && echo docker || echo podman)
KIND          ?= kind
# kind must drive the SAME engine we build and load with. Its podman support is
# opt-in via an env var, so derive it from ENGINE instead of relying on the caller's
# shell — otherwise kind defaults to docker and every cluster command fails with
# "docker: executable file not found" on a podman-only machine.
ifeq ($(ENGINE),podman)
export KIND_EXPERIMENTAL_PROVIDER := podman
endif
# The kubeconfig path, the context, the kind cluster and the kubectl binary are
# written into shell recipes and into KUBECTL, a string the recipes and the hack/
# scripts split on whitespace. A context or kind cluster can come from a kubeconfig
# file's own content. So each must be a plain value, checked here BEFORE any shell
# sees it: letters, digits and . _ - : @ / + = , only (an EKS context ARN and a GKE
# context name fit). SELECTOR_BAD,<value> is nonempty for anything else.
SELECTOR_CHARS := a b c d e f g h i j k l m n o p q r s t u v w x y z A B C D E F G H I J K L M N O P Q R S T U V W X Y Z 0 1 2 3 4 5 6 7 8 9 . _ - : @ / + = ,
SELECTOR_STRIP = $(if $(2),$(call SELECTOR_STRIP,$(subst $(firstword $(2)),,$(1)),$(wordlist 2,$(words $(2)),$(2))),$(1))
SELECTOR_BAD   = $(or $(filter-out 0 1,$(words $(1))),$(call SELECTOR_STRIP,$(1),$(SELECTOR_CHARS)))
SELECTOR_ERROR = must be a plain value (letters, digits and . _ - : @ / + = , only), because these targets write it into shell commands
# KUBECTL is assembled below from KUBECTL_BIN (the kubectl executable, which may be
# overridden, and which every kubectl use here runs, the kind-cluster discovery
# included) and the selected cluster's flags, which must not be: a KUBECTL given
# from outside would replace the flags and act on a cluster no check verified.
KUBECTL_BIN ?= kubectl
ifneq ($(origin KUBECTL),undefined)
$(error KUBECTL is set from the $(origin KUBECTL), which would replace the selected cluster's flags. Unset it; to use another kubectl executable, set KUBECTL_BIN=<path>, and select the cluster with KUBECONFIG, KUBE_CONTEXT or KIND_CLUSTER)
endif
ifneq ($(call SELECTOR_BAD,$(KUBECTL_BIN)),)
$(error KUBECTL_BIN $(SELECTOR_ERROR))
endif
# A KUBECTL_BIN given as a path (it holds a /) is made absolute here, once, so every
# user gets the same executable: recipes, the scripts (some of which change
# directory, or link it from a temporary one) and the fixes the preflight prints. A
# bare name stays a PATH lookup.
ifneq ($(findstring /,$(KUBECTL_BIN)),)
override KUBECTL_BIN := $(abspath $(KUBECTL_BIN))
ifneq ($(call SELECTOR_BAD,$(KUBECTL_BIN)),)
$(error KUBECTL_BIN (as an absolute path) $(SELECTOR_ERROR))
endif
endif
# Target cluster. Defaults to the kind cluster of your CURRENT kube context (so
# `make dev-up` installs into the cluster you are already on — e.g. kind-gofer),
# falling back to "aei". Override explicitly with KIND_CLUSTER=<name>.
CURRENT_KIND_CLUSTER := $(shell $(KUBECTL_BIN) config current-context 2>/dev/null | sed -n 's/^kind-//p')
KIND_CLUSTER  ?= $(if $(CURRENT_KIND_CLUSTER),$(CURRENT_KIND_CLUSTER),aei)
ifneq ($(call SELECTOR_BAD,$(KIND_CLUSTER)),)
$(error KIND_CLUSTER $(SELECTOR_ERROR))
endif
# A kubeconfig FILE passed on the make command line (KUBECONFIG=<file>) retargets every
# kubectl command at that cluster instead of kind. Only the command line counts: a
# KUBECONFIG merely exported in your shell leaves the kind default alone, so the dev
# loop cannot wander onto another cluster. KUBECONFIG_PATH is its absolute path, the
# only form used below; both it and the path as given must be plain values (the
# check on the absolute path alone could miss a part of the given path it drops).
# KUBE_CONTEXT picks a context within the file; not given, it is the file's current
# context, read ONCE here and exported (and SUBMAKE passes it on), so every command
# of this run and of its sub-makes (a preflight's reads and the deploy's writes
# alike) uses that one context even if the file's current context changes meanwhile.
KUBECONFIG_GIVEN := $(filter command line,$(origin KUBECONFIG))
ifneq ($(KUBECONFIG_GIVEN),)
ifneq ($(call SELECTOR_BAD,$(KUBECONFIG))$(call SELECTOR_BAD,$(abspath $(KUBECONFIG))),)
$(error KUBECONFIG $(SELECTOR_ERROR), as given and as an absolute path. Move the file to a plain path)
endif
KUBECONFIG_PATH := $(abspath $(KUBECONFIG))
endif
# An empty KUBE_CONTEXT (given as KUBE_CONTEXT=, or exported empty) counts as not
# given: it would otherwise drop --context, and kubectl would follow whatever
# context is current when each command runs.
ifeq ($(strip $(KUBE_CONTEXT)),)
ifneq ($(KUBECONFIG_GIVEN),)
override KUBE_CONTEXT := $(shell $(KUBECTL_BIN) --kubeconfig '$(KUBECONFIG_PATH)' config current-context 2>/dev/null)
ifeq ($(KUBE_CONTEXT),)
$(error could not read the current context of KUBECONFIG=$(KUBECONFIG_PATH) (is it a kubeconfig file with a current context?). Name the context with KUBE_CONTEXT=<context>)
endif
else
override KUBE_CONTEXT := kind-$(KIND_CLUSTER)
endif
endif
export KUBE_CONTEXT
ifneq ($(call SELECTOR_BAD,$(KUBE_CONTEXT)),)
$(error KUBE_CONTEXT $(SELECTOR_ERROR). Rename the context (kubectl config rename-context) and re-run)
endif
# Every kubectl command is pinned to that one cluster; check-cluster (a dep
# of the install targets) validates it exists and echoes the resolved target.
KUBECTL       := $(KUBECTL_BIN) $(if $(KUBECONFIG_GIVEN),--kubeconfig $(KUBECONFIG_PATH)) --context $(KUBE_CONTEXT)
# SUBMAKE_ARGS pins a sub-make of this Makefile to the same cluster: every one is
# written `$(MAKE) $(SUBMAKE_ARGS) <target>` (which also clears the raw provider
# variables, see CLEAR_PROVIDERS). The context must be passed on its
# command line: one given empty to the outer make (KUBE_CONTEXT=) stays in make's
# recursive flags and would beat the exported value, so a sub-make would read the
# file's current context again. `$(MAKE)` stays literal on the line, so make -n
# still recurses and shows what the sub-make would run; a line holding it must not
# also write to the cluster, since make -n runs such lines.
SUBMAKE_ARGS  = $(CLEAR_PROVIDERS) KUBE_CONTEXT=$(KUBE_CONTEXT) KIND_CLUSTER=$(KIND_CLUSTER)
# How messages name the target, and the argument that selects it again.
TARGET        = $(if $(KUBECONFIG_GIVEN),the cluster in $(KUBECONFIG_PATH),kind cluster '$(KIND_CLUSTER)')
TARGET_ARG    = $(if $(KUBECONFIG_GIVEN),KUBECONFIG=$(KUBECONFIG_PATH) KUBE_CONTEXT=$(KUBE_CONTEXT),KIND_CLUSTER=$(KIND_CLUSTER))
# The platform `make image` builds for (e.g. linux/amd64 for a cloud cluster built from
# an arm64 laptop). Empty builds for the engine's own platform, which is what kind runs.
PLATFORM      ?=
# Render the full install with the manager image set to IMG, and apply it.
APPLY_INSTALL = $(KUBECTL) kustomize controller/config/default | sed 's|image: localhost/aei-manager:dev$$|image: $(IMG)|' | $(KUBECTL) apply -f -
# The signing key's two steps (hack/authority/authority.sh): `provision` creates or
# reuses the key, before the controller is applied; `activate` rolls the controller
# onto it and waits, after the new manifest is applied. The namespace must exist first.
AUTHORITY_NS  = $(KUBECTL) apply -f controller/config/manager/namespace.yaml >/dev/null
AUTHORITY     = KUBECTL="$(KUBECTL)" hack/authority/authority.sh
# Adds a namespace/app to a provider class's spec.tenants if it is missing (a class
# with no tenants refuses every run): ALLOW_TENANT <class> <namespace> [<app>].
ALLOW_TENANT  = KUBECTL="$(KUBECTL)" hack/allowtenant/allow.sh
# Checks what the provider-class policy would refuse on the target cluster: every
# AgentApp and unfinished AgentRun against its class's tenants and placement, with
# the controller's own checks (controller/cmd/aei-preflight). Read-only. It exits 1
# when something in use would be refused, or when it cannot read the cluster in
# full; only a cluster confirmed to have no AEI CRDs passes unchecked
# (hack/preflight). The fixes it prints target the cluster it checked. deploy and
# dev-up run it before changing anything; PREFLIGHT=skip skips it there.
# The fixes name the cluster kubectl actually read: the kubeconfig file and context,
# the kind cluster when the context is its own, or else the context alone; and the
# kubectl executable that read it. Every field the script takes is set here, the
# inactive ones empty, so none is inherited from the caller's environment: a stale
# PREFLIGHT_KUBECTL_BIN or selector would aim the printed fixes elsewhere, and a
# PREFLIGHT_CMD would replace the checker itself.
PREFLIGHT_SEL_KIND = $(if $(KUBECONFIG_GIVEN),,$(if $(filter kind-$(KIND_CLUSTER),$(KUBE_CONTEXT)),$(KIND_CLUSTER)))
PREFLIGHT_RUN = KUBECTL="$(KUBECTL)" PREFLIGHT_KUBECTL_BIN="$(KUBECTL_BIN)" PREFLIGHT_CMD= \
	PREFLIGHT_MANAGER_NAMESPACE=aei-system \
	PREFLIGHT_KUBECONFIG="$(if $(KUBECONFIG_GIVEN),$(KUBECONFIG_PATH))" \
	PREFLIGHT_CONTEXT="$(if $(PREFLIGHT_SEL_KIND),,$(KUBE_CONTEXT))" \
	PREFLIGHT_KIND_CLUSTER="$(PREFLIGHT_SEL_KIND)" hack/preflight/preflight.sh
PREFLIGHT_GATE = [ "$(PREFLIGHT)" = skip ] || { echo "preflight: checking what the provider-class policy would refuse..."; \
	( $(PREFLIGHT_RUN) ) || { echo; \
		echo "Stopped before changing $(TARGET). Fix the BLOCK lines above, then re-run;"; \
		echo "or re-run with PREFLIGHT=skip to upgrade anyway (those uses are then refused)."; exit 1; }; }
# Installs a provider class from a manifest without taking it over: creates it, or
# merge-patches only the fields the manifest sets, never its placement, tenants or
# identity grants (a manifest's are defaults for a new class), so the admin's
# policy is kept: CLASS_APPLY <class> <manifest|->.
CLASS_APPLY   = KUBECTL="$(KUBECTL)" hack/classapply/apply.sh
# The k8s-job sample's runtime namespace. It is created only if missing and then
# managed only while it carries the samples' label, so an existing namespace of the
# same name is never adopted or deleted (hack/samplens). Its name comes from the
# namespace manifest alone, and the policies and class must target the same one.
SAMPLE_RUNTIME_NS_FILE = $(SAMPLES)/runtime-namespace-aei-jobs.yaml
SAMPLE_NS_SCRIPT  = KUBECTL="$(KUBECTL)" hack/samplens/samplens.sh
INSTALL_K8S_JOB   = $(SAMPLE_NS_SCRIPT) ensure $(SAMPLE_RUNTIME_NS_FILE) $(SAMPLES)/runtime-namespace-aei-jobs-policies.yaml \
	$(SAMPLES)/agentproviderclass-k8s-job.yaml && $(CLASS_APPLY) k8s-job $(SAMPLES)/agentproviderclass-k8s-job.yaml

# The sample run the smoke test (re)creates.
SAMPLE_NS     ?= default
SAMPLE_RUN    ?= hello
# Per-provider smoke runs.
SANDBOX_RUN   ?= hello-sandbox
SANDBOX_NS    ?= aei-runtime-pool # where the (app-less) agent-sandbox smoke lands: the {app}-runtime pool
SUBSTRATE_RUN ?= hello-substrate
# The namespace the AgentApp is installed into (set to your app's namespace, e.g.
# APP_NS=gofer, to register it alongside an existing app).
APP_NS        ?= default
SAMPLES       := controller/config/samples
# PROVIDERS = comma-separated LITERAL provider (sandbox platform) names to wire a
# default AgentProviderClass for (e.g. agent-sandbox,agent-substrate). The class
# RESOURCE names read as traits (isolated, durable) so an app references a
# capability, not a platform. `make dev-up` applies these when PROVIDERS is set; it
# does NOT install the upstream substrates themselves.
PROVIDERS     ?=
# PROVIDER_LIST is PROVIDERS, and PROVIDER_ONE is PROVIDER (for `make provider`),
# each parsed once (commas and spaces alike as separators: "k8s-job,agent-substrate"
# or "k8s-job, agent-substrate") and checked against the known providers. They are
# the only forms the recipes and sub-makes use. The check reads the LITERAL value
# ($(value ...)), so make never expands a value given from the command line or the
# environment (which could run make functions) before it is checked; anything with
# a $ in it is simply not a known name. It runs only for the goals that consume each
# variable, before any recipe writes the list into a shell command or installs
# anything: an unknown word could be shell syntax, and a typo late in the list would
# otherwise leave the providers before it installed and the rest not. An unrelated
# goal (make help, say) ignores both.
comma           := ,
KNOWN_PROVIDERS := k8s-job agent-sandbox agent-substrate
PROVIDER_NAMES   = $(strip $(subst $(comma), ,$(1)))
PROVIDER_LIST   :=
PROVIDER_ONE    :=
ifneq ($(filter deploy dev-up up e2e providers,$(or $(MAKECMDGOALS),help)),)
ifneq ($(filter-out $(KNOWN_PROVIDERS),$(call PROVIDER_NAMES,$(value PROVIDERS))),)
$(error PROVIDERS may name only $(KNOWN_PROVIDERS) (separated by commas or spaces); nothing was checked or installed)
endif
PROVIDER_LIST   := $(call PROVIDER_NAMES,$(value PROVIDERS))
endif
ifneq ($(filter provider,$(MAKECMDGOALS)),)
ifneq ($(filter-out $(KNOWN_PROVIDERS),$(call PROVIDER_NAMES,$(value PROVIDER)))$(filter-out 0 1,$(words $(call PROVIDER_NAMES,$(value PROVIDER)))),)
$(error PROVIDER may name only one of $(KNOWN_PROVIDERS); nothing was checked or installed)
endif
PROVIDER_ONE    := $(call PROVIDER_NAMES,$(value PROVIDER))
endif
# The agent-sandbox release that `make install-agent-sandbox` applies (upstream's
# Standard Install: core + extensions). Bump it as new releases land, or override
# per run: make install-agent-sandbox AGENT_SANDBOX_VERSION=v1.0.14
#
# v1.0.0 removed the v1alpha1 API and the conversion webhook. A cluster already on
# v0.5.2 or later upgrades in place (install-agent-sandbox also removes the webhook
# objects the old release left behind). One on an older release must go through
# v0.5.x and its storage migration first, or the API server rejects the new CRDs:
# https://github.com/kubernetes-sigs/agent-sandbox/blob/main/docs/api-migration-guide.md
#
# Since v1.0.13 a Sandbox keeps its Finished condition once set and reports
# Finished=False (NotFinished) for a replacement Pod, and deleting or evicting a
# running Pod (kubectl drain) no longer marks it finished: the controller makes a
# new Pod instead. The agent-sandbox provider ends a run only on Finished=True, so
# a drained run no longer fails at once; it ends as any run does, by /complete,
# by its Pod failing, or at its deadline.
#
# v1.0.15 added spec.persistentVolumeClaimRetentionPolicy, which applies only to
# PVCs made from volumeClaimTemplates. The Sandboxes this provider creates set no
# volumeClaimTemplates (providers/agentsandbox/lifecycle_test.go checks), so it
# changes nothing for AEI runs.
AGENT_SANDBOX_VERSION ?= v1.0.15
# The agent-substrate checkout `make install-agent-substrate` builds from. Substrate
# has no published install manifest — it builds from source — so this tracks a git
# ref (default main; substrate is very early, so expect breakage). Overridable.
AGENT_SUBSTRATE_REF ?= main
# The gVisor release `make install-gvisor` puts on the nodes, as it appears under
# storage.googleapis.com/gvisor/releases/ — "release/latest", or a dated pin like
# release/20261109 (20260721 or later: the first release published as a tarball).
GVISOR_RELEASE ?= release/latest
# The isolation class the 'isolated' class applies to every run. It is a RuntimeClass
# name: the pod-shaped providers put it on the runtime pod, so the cluster must have
# a RuntimeClass by this name. The default, gvisor, is what install-gvisor provides on
# kind. On a cluster with a different sandbox runtime, name its RuntimeClass instead,
# e.g. ISOLATION_CLASS=kata-vm-isolation for AKS Pod Sandboxing (Kata).
#
# When it is not given, a cluster that already has the 'isolated' class keeps that
# class's isolation, and only a cluster without one gets gvisor. Several targets
# re-apply the class (agent-sandbox-enable, agent-sandbox-smoke, provider), and
# without this a later run of one of them would quietly reset a Kata cluster to gvisor.
#
# The taints the 'isolated' class's runs tolerate, as the class's `tolerations`
# parameter: "key=value:NoSchedule[,…]", the form `kubectl taint` uses. Set it to the
# taint on a node pool reserved for agent runs, e.g. the one create-aks puts on the
# Kata pool. A change reaches runs that start after it, with no controller restart;
# runs already going keep the settings they started with.
#
# The 'isolated' class's run-pod shape, its parameters of the same name (see the
# class sample): RUNTIME_RUN_AS_USER (runAsUser, default 65532), RUNTIME_READ_ONLY_ROOT
# (readOnlyRootFilesystem, true|false), RUNTIME_SCRATCH (scratchSize, e.g. 2Gi: a
# writable /tmp), RUNTIME_REQUESTS and RUNTIME_LIMITS (requests / limits,
# "cpu=250m,memory=1Gi"). Under Kata the memory limit sizes each run's VM.
# RUNTIME_EGRESS (runtimeEgress, aei|admin) is who owns egress in the runtime
# namespaces AEI creates: set admin BEFORE the first run if the cluster's own
# policies already govern runtime egress.
#
# Like ISOLATION_CLASS, each keeps the live class's value when not given; set to ""
# (e.g. RUNTIME_LIMITS=) it clears it. None is a make variable with a default: make
# passes them through as given (command line or environment) to
# hack/isolatedclass/apply.sh, which reads the live class once as data, stops if it
# cannot (anything but NotFound), and renders the sample without putting any value
# into shell source.
APPLY_ISOLATED_CLASS = KUBECTL="$(KUBECTL)" KIND_CLUSTER="$(KIND_CLUSTER)" hack/isolatedclass/apply.sh $(SAMPLES)/agentproviderclass-agent-sandbox.yaml
# The local registry the durable substrate pulls actor images from (stood up by
# install-agent-substrate). agent-substrate-enable builds the ateom-gvisor image here
# and pins the durable class's ateomImage to the pushed digest.
SUBSTRATE_REGISTRY ?= localhost:5001
# The in-cluster address of that registry, for the aei-controller to READ image configs
# (it resolves each durable app image's entrypoint for the ActorTemplate, since ate does
# not derive the process command from the image). agent-substrate-enable sets it as the
# controller's AEI_REGISTRY_REWRITE target and install-agent-substrate publishes the
# matching Service. In a real cluster this is unused — the controller reads the image
# ref's own registry directly.
SUBSTRATE_REGISTRY_SERVICE ?= kind-registry.default.svc.cluster.local:5000
# The golden-snapshot storage PREFIX for durable actors. The durable class carries it
# and AEI derives a per-app path (<prefix><actor>). On kind, gs:// routes to the
# in-cluster rustfs, whose bucket the ate install names "ate-snapshots".
SNAPSHOT_LOCATION ?= gs://ate-snapshots/
# KIND_CONFIG is the kind cluster config `kind-up`/`dev-up` builds with. It defaults
# to a config carrying the feature gates Agent Substrate needs (see the file), so ONE
# cluster runs every provider — the gates are inert for the others. It only affects
# CREATION (gates can't be added to a running cluster), so after changing it recreate:
# make down && make dev-up. Set KIND_CONFIG= (empty) to build a plain cluster.
KIND_CONFIG   ?= hack/kind/cluster.yaml

.DEFAULT_GOAL := help

.PHONY: help
help: ## list targets
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'

## ── cluster lifecycle ─────────────────────────────────────────────────────────

# Targets that only make sense on kind (they create the cluster, load images into its
# nodes, or exec into them) depend on this, so they fail clearly against a kubeconfig.
.PHONY: require-kind
require-kind:
	@[ -z "$(KUBECONFIG_GIVEN)" ] || { \
		echo "ERROR: '$(MAKECMDGOALS)' includes a kind-only step, but KUBECONFIG=$(KUBECONFIG_PATH) targets another cluster."; \
		echo "       On a non-kind cluster: push the image (make push IMG=...), then make deploy KUBECONFIG=... IMG=..."; \
		exit 1; }
	@# A kind-only step acts on the nodes of KIND_CLUSTER (create, tune, load) and on
	@# the API through KUBE_CONTEXT; both must be the same cluster, or a check could
	@# read one while the change lands on another.
	@[ "$(KUBE_CONTEXT)" = "kind-$(KIND_CLUSTER)" ] || { \
		echo "ERROR: '$(MAKECMDGOALS)' includes a kind-only step for kind cluster '$(KIND_CLUSTER)', but"; \
		echo "       KUBE_CONTEXT=$(KUBE_CONTEXT) points kubectl elsewhere. Nothing was checked or changed."; \
		echo "       Drop KUBE_CONTEXT, or set it to kind-$(KIND_CLUSTER) (or pick the cluster with KIND_CLUSTER=<name>)."; \
		exit 1; }
	@# (A KUBECTL given from outside never gets here: the Makefile refuses it at the
	@# top, for every target.)

# require-kind-cluster is require-kind for a step that writes to an EXISTING kind
# cluster through kubectl: the cluster must be listed, and its context must talk to
# the API server kind reports for it. (Local teardown, kind-down, needs neither.)
.PHONY: require-kind-cluster
require-kind-cluster: require-kind
	@$(call KIND_ENDPOINT_CHECK,existing)

# KIND_ENDPOINT_CHECK,<mode> lists the kind clusters and fails if that fails: a failed
# listing proves nothing about the cluster. For a listed KIND_CLUSTER it checks that
# KUBE_CONTEXT talks to the API server kind reports for it (a context name alone
# proves nothing: another kubeconfig can hold one of the same name), and sets
# exists=1. An absent cluster passes only in mode "create", for the steps that
# create it.
KIND_ENDPOINT_CHECK = clusters=$$($(KIND) get clusters) || { \
		echo "ERROR: could not list kind clusters, so kind cluster '$(KIND_CLUSTER)' was not verified."; \
		echo "       Nothing was checked or changed. Is the container engine running?"; exit 1; }; \
	exists=; \
	if printf '%s\n' "$$clusters" | grep -qx -- '$(KIND_CLUSTER)'; then \
		want=$$($(KIND) get kubeconfig --name '$(KIND_CLUSTER)' 2>/dev/null | sed -n 's/^ *server: *//p' | head -n 1); \
		have=$$($(KUBECTL) config view --minify -o jsonpath='{.clusters[0].cluster.server}' 2>/dev/null); \
		[ -n "$$want" ] && [ "$$want" = "$$have" ] || { \
			echo "ERROR: context $(KUBE_CONTEXT) talks to '$${have:-<nothing>}', but kind cluster"; \
			echo "       '$(KIND_CLUSTER)' serves '$${want:-<unknown>}'. Nothing was checked or changed."; \
			echo "       Fix the context (kind export kubeconfig --name $(KIND_CLUSTER)), then re-run."; \
			exit 1; }; \
		exists=1; \
	elif [ "$(1)" != create ]; then \
		echo "ERROR: kind cluster '$(KIND_CLUSTER)' does not exist. Create it first: make kind-up KIND_CLUSTER=$(KIND_CLUSTER)"; \
		exit 1; \
	fi

.PHONY: kind-up
kind-up: require-kind ## create the kind cluster if missing (reuses an existing one); KIND_CONFIG=<file> customizes creation
	@$(call KIND_ENDPOINT_CHECK,create); \
	if [ -n "$$exists" ]; then \
		echo "reusing existing kind cluster '$(KIND_CLUSTER)'"; \
	else \
		$(KIND) create cluster --name $(KIND_CLUSTER) $(if $(KIND_CONFIG),--config $(KIND_CONFIG)); \
	fi
	@# Per-node runtime tuning. Applied on every kind-up (create OR reuse), idempotent
	@# and best-effort, so a cluster is never left half-tuned:
	@#   * proxy ARP — gVisor pod-to-pod loopback (Agent Substrate and agent-sandbox
	@#     both use gVisor); inert on a non-gVisor cluster.
	@#   * unlimited pids — podman caps each node container at 2048 tasks (docker does
	@#     not). One gVisor pod costs a runsc sandbox process, a gofer process, and the
	@#     agent's own threads, so a fan-out of a few dozen isolated runs exhausts the
	@#     node's task budget and runsc dies with "failed to create new OS thread
	@#     ... errno=11". That is a dev-cluster ceiling, not a workload limit, so lift it.
	@for n in $$($(KIND) get nodes --name $(KIND_CLUSTER) 2>/dev/null); do \
		$(ENGINE) exec "$$n" sysctl -w net.ipv4.conf.all.proxy_arp=1 >/dev/null 2>&1 || true; \
		$(ENGINE) update --pids-limit=-1 "$$n" >/dev/null 2>&1 || true; \
	done
	@$(KUBECTL) cluster-info >/dev/null && echo "kind cluster '$(KIND_CLUSTER)' ready"

.PHONY: kind-down
kind-down: require-kind ## delete the kind cluster
	$(KIND) delete cluster --name $(KIND_CLUSTER)

.PHONY: check-cluster
check-cluster: ## verify the target cluster is reachable (echoes the resolved target)
ifneq ($(KUBECONFIG_GIVEN),)
	@[ -f "$(KUBECONFIG_PATH)" ] || { echo "ERROR: kubeconfig not found: $(KUBECONFIG_PATH)"; exit 1; }
	@$(KUBECTL) get --raw /version >/dev/null 2>&1 || { \
		echo "ERROR: cannot reach the cluster in $(KUBECONFIG_PATH)$(if $(KUBE_CONTEXT), (context $(KUBE_CONTEXT)))."; \
		echo "contexts in that file:"; $(KUBECTL) config get-contexts -o name 2>/dev/null | sed 's/^/  - /'; \
		exit 1; }
	@echo "→ targeting context '$$($(KUBECTL) config view --minify -o jsonpath='{.current-context}')' at $$($(KUBECTL) config view --minify -o jsonpath='{.clusters[0].cluster.server}') ($(KUBECONFIG_PATH))"
else
	@$(KUBECTL_BIN) config get-contexts -o name 2>/dev/null | grep -qx kind-$(KIND_CLUSTER) || { \
		echo "ERROR: kube context 'kind-$(KIND_CLUSTER)' not found — AEI would install nowhere."; \
		$(KUBECTL_BIN) config current-context >/dev/null 2>&1 || \
			echo "(your kube current-context is not set, so KIND_CLUSTER fell back to '$(KIND_CLUSTER)'.)"; \
		echo "kind contexts in your kubeconfig:"; \
		$(KUBECTL_BIN) config get-contexts -o name 2>/dev/null | sed -n 's/^kind-/  - /p' | grep . || \
			echo "  (none — create one with: make up KIND_CLUSTER=<name>)"; \
		echo "Then: make <target> KIND_CLUSTER=<name>  (or first: kubectl config use-context kind-<name>)"; \
		echo "For a non-kind cluster: make <target> KUBECONFIG=<file>"; \
		exit 1; }
	@echo "→ targeting kind cluster '$(KIND_CLUSTER)' (context kind-$(KIND_CLUSTER))"
endif

# An example non-kind cluster (create-aks, delete-aks). Everything Azure-specific is
# in hack/aks/.
include hack/aks/aks.mk

## ── build & deploy ────────────────────────────────────────────────────────────

.PHONY: image
image: ## build the manager image (context = repo root); PLATFORM=linux/amd64 cross-builds
	$(MAKE) $(CLEAR_PROVIDERS) -C controller docker-build IMG=$(IMG) ENGINE=$(ENGINE) PLATFORM=$(PLATFORM)

# A non-kind cluster pulls the manager from a registry, so the image needs a registry
# name and the nodes' platform. The dev default (localhost/...) is not pushable.
.PHONY: push
push: ## build + push the manager image: IMG=<registry>/aei-manager:<tag> [PLATFORM=linux/amd64]
	@case "$(IMG)" in localhost/*) \
		echo "ERROR: IMG=$(IMG) is the kind dev tag. Set IMG=<registry>/aei-manager:<tag>."; exit 1;; esac
	$(MAKE) $(SUBMAKE_ARGS) image IMG=$(IMG) PLATFORM=$(PLATFORM)
	$(ENGINE) push $(IMG)

.PHONY: load
load: require-kind-cluster check-cluster ## load the manager image into the kind cluster
	$(MAKE) $(CLEAR_PROVIDERS) -C controller kind-load IMG=$(IMG) ENGINE=$(ENGINE) KIND=$(KIND) KIND_CLUSTER=$(KIND_CLUSTER)

.PHONY: install
install: check-cluster ## install just the CRDs
	$(KUBECTL) apply -k controller/config/crd

# deploy brings AEI up on a cluster that already exists: it provisions (or reuses) the
# signing key, applies the CRDs, RBAC and the manager (with its image set to IMG),
# rolls the controller onto the key and waits for it, and wires the PROVIDERS
# classes. The key comes first because the controller refuses to start without one;
# the rollout wait comes after the apply, because a Deployment from an older install
# may not be able to start on an Ed25519-only secret until the new manifest lands.
# It does NOT build, push or load the image: on kind it must already be loaded (make
# load / make dev-up); on any other cluster IMG must be pullable from a registry
# (make push). It is the whole install for a non-kind cluster:
#     make deploy KUBECONFIG=<file> IMG=<registry>/aei-manager:<tag> PROVIDERS=k8s-job
# Use a new tag per build: the pod only re-pulls when the image reference changes.
.PHONY: deploy
deploy: check-cluster ## preflight, provision/reuse the signing key, install CRDs + RBAC + the manager at IMG, roll onto the key, wire PROVIDERS
	@$(PREFLIGHT_GATE)
	@$(AUTHORITY_NS)
	@$(AUTHORITY) provision
	$(APPLY_INSTALL)
	@$(AUTHORITY) activate || { \
		echo; echo "controller not ready — check: $(KUBECTL) -n aei-system get pods"; \
		echo "If its pod is ImagePullBackOff, the image '$(IMG)' is not available to $(TARGET):"; \
		echo "  kind: make load $(TARGET_ARG)      other clusters: make push IMG=<registry>/aei-manager:<tag>"; \
		exit 1; }
	@[ -z "$(PROVIDER_LIST)" ] || $(MAKE) $(SUBMAKE_ARGS) providers PROVIDERS="$(PROVIDER_LIST)"
	@echo "AEI is up on $(TARGET). App devs: 'make public-key $(TARGET_ARG)', then register + smoke."

# preflight is the check deploy and dev-up run first, on its own: run it against a
# cluster before upgrading AEI there, and again after granting tenants, until it
# reports nothing refused. It reads the cluster and changes nothing.
#     make preflight KUBECONFIG=<file>
.PHONY: preflight
preflight: check-cluster ## read-only: list every AgentApp/unfinished AgentRun its provider class's tenants or placement would refuse
	@$(PREFLIGHT_RUN)

.PHONY: undeploy
undeploy: ## remove the operator (leaves the cluster running)
	$(MAKE) $(CLEAR_PROVIDERS) -C controller undeploy KUBECTL="$(KUBECTL)"

## ── one-shot orchestration ────────────────────────────────────────────────────

# dev-up brings AEI up on the cluster named by KIND_CLUSTER (default: your current
# kind context, else "aei"), CREATING that kind cluster if it does not exist, then
# building the single controller image (it embeds every in-process provider),
# loading it, (re)deploying, and rolling the pod so a same-tag :dev rebuild is
# picked up. Override the target with KIND_CLUSTER=<name> (env var or make arg) —
# e.g. when you have multiple clusters. dev-down removes AEI (keeps the cluster);
# down deletes the whole cluster.

.PHONY: dev-up
# On an existing cluster the preflight gate runs first, before kind-up retunes its
# nodes or load replaces the node-local manager image (which a restarted controller
# pod would pick up even if the gate then stopped). A cluster that does not exist
# yet is a fresh install, with nothing to check.
dev-up: require-kind ## create the cluster if needed, preflight, provision/reuse the signing key, build+load+deploy AEI
	@$(call KIND_ENDPOINT_CHECK,create); \
	if [ -n "$$exists" ]; then $(PREFLIGHT_GATE); fi
	@$(MAKE) $(SUBMAKE_ARGS) --no-print-directory kind-up image load KIND_CLUSTER="$(KIND_CLUSTER)"
	@$(AUTHORITY_NS)
	@$(AUTHORITY) provision
	$(APPLY_INSTALL)
	@echo "rolling the controller to pick up the freshly loaded image..."
	@$(KUBECTL) -n aei-system rollout restart deploy/aei-controller
	@$(AUTHORITY) activate || { \
		echo; echo "controller not ready — check: $(KUBECTL) -n aei-system get pods"; exit 1; }
	@[ -z "$(PROVIDER_LIST)" ] || $(MAKE) $(SUBMAKE_ARGS) providers KIND_CLUSTER="$(KIND_CLUSTER)" PROVIDERS="$(PROVIDER_LIST)"
	@echo "AEI is up on kind cluster '$(KIND_CLUSTER)'. App devs: 'make public-key', then register + smoke."

.PHONY: dev-down
dev-down: undeploy ## remove AEI from the cluster (leaves the cluster running)

.PHONY: up
up: dev-up ## alias for dev-up (create/reuse the cluster, then install AEI)

.PHONY: down
down: kind-down ## delete the whole kind cluster

.PHONY: e2e
e2e: up smoke ## full loop: stand AEI up, then drive a run to Succeeded

# Run-credential signing authority (docs/design.md, Contract 3). AEI is the sole
# minter: `authority` provisions a PLATFORM Ed25519 keypair into the aei-signing
# secret; apps consume only the public key (`public-key`) and feed the platform
# nothing secret. The controller refuses to start without a key, and the default
# install ships none, so deploy and dev-up run this BEFORE applying the controller.
# It never replaces a key: a verify-only app (e.g. gofer's web tier) reads the public
# key at its own deploy time, so a new key means redeploying that app. `undeploy`
# deletes the aei-system namespace and the key with it. Run alone, it also rolls a
# running controller onto the key and waits, so re-running it finishes an
# interrupted activation. hack/authority/authority.sh has the details (conditional
# writes, the key stamped on the pod template); its tests use a fake kubectl.
.PHONY: authority
authority: check-cluster ## provision the platform Ed25519 signing key (never replaces one) and roll the controller onto it
	@$(AUTHORITY_NS)
	@$(AUTHORITY)

# public-key prints the key that verifies the controller's credentials: derived from
# the secret's private key and checked against its AEI_ED25519_PUBLIC_KEY (a stale
# field fails instead of being printed). It is read-only, and works when that field
# is absent (e.g. an immutable secret holding only the private key).
.PHONY: public-key
public-key: check-cluster ## print AEI's run-credential verification (public) key for app developers
	@$(AUTHORITY) public-key

## ── samples & smoke test (k8s-job: no external substrate) ─────────────────────

.PHONY: samples
samples: ## install the default (generic) k8s-job provider class and its aei-jobs runtime namespace; grants no tenant
	@$(INSTALL_K8S_JOB)

.PHONY: register-app
register-app: install samples ## register an app: apply its AgentApp (its own runtime image + scopes) and let it use the k8s-job class
	$(KUBECTL) -n $(APP_NS) apply -f $(SAMPLES)/agentapp.yaml
	@$(ALLOW_TENANT) k8s-job $(APP_NS) hello
	@echo "registered app in namespace '$(APP_NS)' on $(TARGET)."
	@echo "Serve dispatch with a running control plane (make dev-up); for a verify-only"
	@echo "app, provision the authority (make authority) and share it (make public-key)."

.PHONY: unregister-app
unregister-app: ## remove the AgentApp (leaves the generic class + CRDs)
	-$(KUBECTL) -n $(APP_NS) delete -f $(SAMPLES)/agentapp.yaml --ignore-not-found

.PHONY: smoke
smoke: check-cluster samples ## let SAMPLE_NS's AgentRuns use the k8s-job class, then dispatch a sample AgentRun there and wait for it to Succeed
	@$(ALLOW_TENANT) k8s-job $(SAMPLE_NS)
	@$(KUBECTL) -n $(SAMPLE_NS) delete agentrun $(SAMPLE_RUN) --ignore-not-found >/dev/null 2>&1 || true
	$(KUBECTL) -n $(SAMPLE_NS) apply -f $(SAMPLES)/agentrun.yaml
	@echo "waiting for AgentRun/$(SAMPLE_RUN) to finish..."
	@for i in $$(seq 1 90); do \
		phase=$$($(KUBECTL) -n $(SAMPLE_NS) get agentrun $(SAMPLE_RUN) -o jsonpath='{.status.phase}' 2>/dev/null); \
		case "$$phase" in \
			Succeeded) echo "  AgentRun/$(SAMPLE_RUN) Succeeded"; $(KUBECTL) -n $(SAMPLE_NS) get agentrun $(SAMPLE_RUN) -o wide; exit 0;; \
			Failed)    echo "  AgentRun/$(SAMPLE_RUN) Failed"; $(KUBECTL) -n $(SAMPLE_NS) get agentrun $(SAMPLE_RUN) -o yaml; exit 1;; \
			*)         printf '  phase=%s\r' "$${phase:-<pending>}";; \
		esac; \
		sleep 2; \
	done; \
	echo; echo "timed out waiting for AgentRun/$(SAMPLE_RUN); recent controller logs:"; \
	$(KUBECTL) -n aei-system logs deploy/aei-controller --tail=40; exit 1

.PHONY: k8s-job-smoke
k8s-job-smoke: smoke ## alias for smoke (the k8s-job round-trip to Succeeded)

# The aei-jobs namespace is deleted, with any run still in it, only if the samples
# created it (it carries their label); one an administrator owns is left alone.
.PHONY: samples-delete
samples-delete: ## remove the sample run + k8s-job class, and the aei-jobs namespace if the samples created it
	-$(KUBECTL) -n $(SAMPLE_NS) delete agentrun $(SAMPLE_RUN) --ignore-not-found
	-$(KUBECTL) delete -f $(SAMPLES)/agentproviderclass-k8s-job.yaml --ignore-not-found
	@# Not ignored: an absent or administrator-owned namespace already succeeds,
	@# so a failure here means the cleanup is incomplete.
	@$(SAMPLE_NS_SCRIPT) delete $(SAMPLE_RUNTIME_NS_FILE)

# allow-tenant lets a namespace (and, with TENANT_APP, one AgentApp in it) use a
# provider class. A class refuses every run from a namespace/app its spec.tenants
# does not list, whatever identity the run asks for. TENANT_APP empty means the
# namespace's declarative AgentRuns; "*" as TENANT_NS or TENANT_APP matches any.
# It only adds, so it never drops an entry already there. The values are read from
# the environment (make exports command-line variables), never as shell source.
#     make allow-tenant CLASS=isolated TENANT_NS=gofer TENANT_APP=gofer
.PHONY: allow-tenant
allow-tenant: check-cluster ## let a namespace/app use a provider class: CLASS=<class> TENANT_NS=<namespace> [TENANT_APP=<app>]
	@$(ALLOW_TENANT) "$${CLASS:-}" "$${TENANT_NS:-}" "$${TENANT_APP:-}"

## ── provider prerequisites (delegated to each substrate's own tooling) ────────
# AEI does NOT own these substrates. Install each with its own operator/CLI, then
# run the matching *-enable target to apply only the AEI-side delta. As a dev
# convenience, `make install-agent-sandbox` wraps upstream agent-sandbox's own
# published install manifest (still that project's asset, pinned by version).

# providers wires a default (trait-named) AgentProviderClass — plus the AEI-side
# RBAC where a provider needs it — for each LITERAL provider name in PROVIDERS. It
# does NOT preflight or install the upstream substrate (bring that with its own
# tooling); a class can exist before its substrate does. Named classes: k8s-job
# → k8s-job, agent-sandbox → isolated, agent-substrate → durable. A class lists no
# tenants of its own, so it refuses every run until `make allow-tenant` (or an
# admin's edit) says which namespaces and apps may use it.
.PHONY: providers
providers: check-cluster ## wire default AgentProviderClasses for PROVIDERS=<name,…> (literal provider names)
	@for p in $(PROVIDER_LIST); do \
		echo "wiring provider class for '$$p'"; \
		case "$$p" in \
			k8s-job) $(INSTALL_K8S_JOB) || exit 1;; \
			agent-sandbox) $(KUBECTL) apply -f controller/config/rbac/agent-sandbox.yaml || exit 1; \
				$(APPLY_ISOLATED_CLASS) || exit 1;; \
			agent-substrate) $(KUBECTL) apply -f controller/config/rbac/agent-substrate.yaml || exit 1; \
				$(CLASS_APPLY) durable $(SAMPLES)/agentproviderclass-agent-substrate.yaml || exit 1;; \
			"") ;; \
			*) echo "  unknown provider '$$p' (known: k8s-job, agent-sandbox, agent-substrate)"; exit 1;; \
		esac; \
	done
	@# On a line of its own: make -n runs any line that recurses, so the sub-make
	@# must not share one with the writes above. durable-class-hints only reads.
	@case " $(PROVIDER_LIST) " in *" agent-substrate "*) $(MAKE) $(SUBMAKE_ARGS) durable-class-hints;; esac

# provider is the singular convenience over `providers`: install ONE provider's
# default (trait-named) class on the target cluster. Provider classes are
# cluster-scoped, so install several on one cluster to A/B-swap at runtime — just
# repoint an app's spec.providerClassName (e.g. gofer: AGENT_PROVIDER_CLASS=isolated
# make dev-up), no redeploy of AEI needed. `make status` lists what is installed.
#     make provider PROVIDER=k8s-job
#     make provider PROVIDER=agent-sandbox   # then: make install-agent-sandbox for the substrate
.PHONY: provider
provider: ## install ONE provider's default class: PROVIDER=<k8s-job|agent-sandbox|agent-substrate>
	@test -n "$(PROVIDER_ONE)" || { echo "usage: make provider PROVIDER=<k8s-job|agent-sandbox|agent-substrate>"; exit 1; }
	@$(MAKE) $(SUBMAKE_ARGS) providers PROVIDERS="$(PROVIDER_ONE)" KIND_CLUSTER="$(KIND_CLUSTER)"

.PHONY: install-agent-sandbox
install-agent-sandbox: check-cluster ## install upstream agent-sandbox (core + extensions) at AGENT_SANDBOX_VERSION
	@echo "installing agent-sandbox $(AGENT_SANDBOX_VERSION) (core + extensions) on $(TARGET)..."
	@# hack/agentsandbox/install.sh labels agent-sandbox-system first, Pod Security
	@# "baseline", which upstream's controller meets (run pods live elsewhere); it keeps
	@# an admin's own enforce label and stops on "restricted". It applies upstream's
	@# manifest without its Namespace, so the apply cannot drop the namespace's labels.
	KUBECTL="$(KUBECTL)" hack/agentsandbox/install.sh https://github.com/kubernetes-sigs/agent-sandbox/releases/download/$(AGENT_SANDBOX_VERSION)/sandbox-with-extensions.yaml
	@echo "waiting for the Sandbox CRD to be established..."
	$(KUBECTL) wait --for=condition=established --timeout=60s crd/sandboxes.agents.x-k8s.io
	@# Upstream's post-upgrade cleanup for a cluster that had a pre-1.0 release: the
	@# conversion webhook's objects, which v1.0.0 no longer ships. Nothing to do on a
	@# fresh install.
	@$(KUBECTL) delete -n agent-sandbox-system svc/agent-sandbox-webhook-service \
		secret/agent-sandbox-webhook-certs role/agent-sandbox-controller \
		rolebinding/agent-sandbox-controller --ignore-not-found
	$(KUBECTL) -n agent-sandbox-system rollout status deploy/agent-sandbox-controller --timeout=180s
	@echo "agent-sandbox $(AGENT_SANDBOX_VERSION) installed on $(TARGET). Enable the AEI-side delta with:"
	@echo "  make agent-sandbox-enable $(TARGET_ARG)   (or wire a class via PROVIDERS=agent-sandbox on make dev-up / make deploy)"

# install-agent-substrate installs the UPSTREAM agent-substrate ("ate") FROM SOURCE
# (it has no published manifest): it clones the repo, stands up the local image registry
# its ko build pushes to, and runs substrate's own install-ate-kind.sh against this
# cluster (which dev-up already built substrate-compatible). Heavy + tracks main; see
# hack/install-agent-substrate.sh. Then `make agent-substrate-enable` applies the
# AEI-side 'durable' class.
.PHONY: install-agent-substrate
install-agent-substrate: require-kind-cluster check-cluster ## clone+build+install upstream agent-substrate (ate) from source (git+go+engine; AGENT_SUBSTRATE_REF=main)
	AGENT_SUBSTRATE_REF="$(AGENT_SUBSTRATE_REF)" KIND_CLUSTER="$(KIND_CLUSTER)" KIND="$(KIND)" ENGINE="$(ENGINE)" KUBECTL_BIN="$(KUBECTL_BIN)" hack/install-agent-substrate.sh

# install-gvisor makes `defaultIsolationClass: gvisor` real on kind. AEI resolves a
# run's isolation class to a pod runtimeClassName, so the cluster needs runsc on each
# node plus a matching RuntimeClass — a stock kind node has neither, and the
# pod-shaped providers then refuse to dispatch rather than run unisolated. Works on a
# running cluster (no recreation) and is idempotent. Agent Substrate's own gVisor does
# NOT satisfy this: it is not registered as a containerd runtime handler.
.PHONY: install-gvisor
install-gvisor: require-kind-cluster check-cluster ## install runsc on every node + the gvisor RuntimeClass (needed by defaultIsolationClass: gvisor)
	KIND_CLUSTER="$(KIND_CLUSTER)" KIND="$(KIND)" ENGINE="$(ENGINE)" GVISOR_RELEASE="$(GVISOR_RELEASE)" KUBECTL_BIN="$(KUBECTL_BIN)" hack/install-gvisor.sh

.PHONY: agent-sandbox-enable
agent-sandbox-enable: ## grant the controller Sandbox RBAC + a sample class (needs upstream agent-sandbox)
	@$(KUBECTL) get crd sandboxes.agents.x-k8s.io >/dev/null 2>&1 || { \
		echo "ERROR: the Sandbox CRD is not installed."; \
		echo "Install it with 'make install-agent-sandbox' (upstream core + extensions),"; \
		echo "  or with agent-sandbox's own tooling (kubernetes-sigs/agent-sandbox),"; \
		echo "  then re-run this target."; \
		exit 1; }
	$(KUBECTL) apply -f controller/config/rbac/agent-sandbox.yaml
	$(APPLY_ISOLATED_CLASS)
	@echo "agent-sandbox enabled. RBAC is evaluated server-side per request, so a"
	@echo "running controller picks up the new Sandbox permission with no restart."

.PHONY: agent-substrate-enable
agent-substrate-enable: require-kind-cluster ## make durable ready: RBAC, namespace, registry route, ateom image + a CONFIGURED durable class (needs upstream ate)
	@$(KUBECTL) get svc -n ate-system atenet-router >/dev/null 2>&1 || { \
		echo "ERROR: atenet-router not found in namespace ate-system."; \
		echo "Install the substrate first: make install-agent-substrate KIND_CLUSTER=$(KIND_CLUSTER)"; \
		exit 1; }
	$(KUBECTL) apply -f controller/config/rbac/agent-substrate.yaml
	$(CLASS_APPLY) durable $(SAMPLES)/agentproviderclass-agent-substrate.yaml
	@# AEI materializes the actor's ActorTemplate + WorkerPool in the class's
	@# templateNamespace (default aei-actors) but does not create that namespace itself
	@# (it is the admin's placement namespace for durable actor pods), so ensure it here.
	@tns=$$($(KUBECTL) get agentproviderclasses.agents.x-k8s.io durable -o jsonpath='{.spec.parameters.templateNamespace}' 2>/dev/null); \
	[ -n "$$tns" ] || tns=aei-actors; \
	echo "  durable actor namespace: $$tns"; \
	$(KUBECTL) create namespace "$$tns" --dry-run=client -o yaml | $(KUBECTL) apply -f - >/dev/null
	@# Point the controller at an in-cluster route to the app-image registry so it can read
	@# each image's entrypoint for the durable ActorTemplate (ate needs an explicit command;
	@# the controller pod cannot reach the nodes' localhost:5001). A no-op in a real cluster,
	@# where the image ref's own registry is reachable from the controller.
	@$(KUBECTL) -n aei-system set env deployment/aei-controller -c manager \
		AEI_REGISTRY_REWRITE="$(SUBSTRATE_REGISTRY)=http://$(SUBSTRATE_REGISTRY_SERVICE)" \
		|| echo "  WARNING: could not set AEI_REGISTRY_REWRITE on aei-controller (deployed? run 'make dev-up')."
	@# Build the substrate ateom-gvisor image so AEI can materialize the WorkerPool,
	@# then configure the durable class with the pushed digest + snapshot prefix. If the
	@# build is unavailable, fall back to snapshotLocation only (admin supplies a pool).
	@ateom=$$(SUBSTRATE_REGISTRY="$(SUBSTRATE_REGISTRY)" hack/build-ateom-image.sh || true); \
	if [ -n "$$ateom" ]; then \
		echo "  ateom-gvisor image: $$ateom"; \
		$(KUBECTL) patch agentproviderclasses.agents.x-k8s.io durable --type=merge \
			-p "{\"spec\":{\"parameters\":{\"snapshotLocation\":\"$(SNAPSHOT_LOCATION)\",\"ateomImage\":\"$$ateom\"}}}"; \
	else \
		echo "  WARNING: ateom-gvisor build unavailable; configuring snapshotLocation only."; \
		echo "           AEI will not create the WorkerPool - provide one labeled aei.dev/worker-pool=aei."; \
		$(KUBECTL) patch agentproviderclasses.agents.x-k8s.io durable --type=merge \
			-p "{\"spec\":{\"parameters\":{\"snapshotLocation\":\"$(SNAPSHOT_LOCATION)\"}}}"; \
	fi
	@# New runs use the patched class without a restart, but the app warmer acts when an
	@# AgentApp changes, not when its class does. Restart the controller so an already
	@# deployed app (its AgentApp bound to this class) is warmed again with the
	@# configured snapshotLocation/ateomImage and provisions its actor.
	@$(KUBECTL) -n aei-system rollout restart deploy/aei-controller 2>/dev/null \
		|| echo "  (aei-controller not deployed; it will read the configured class on next start)"
	@$(KUBECTL) -n aei-system rollout status deploy/aei-controller --timeout=120s 2>/dev/null || true
	@echo "agent-substrate enabled (durable class configured)."
	@$(MAKE) $(SUBMAKE_ARGS) durable-class-hints KIND_CLUSTER="$(KIND_CLUSTER)"

# durable-class-hints warns when the 'durable' class lacks the ate infra params AEI
# needs to auto-provision an app's actor (the sample ships them empty). Shared by
# agent-substrate-enable and the `providers` wiring so both paths surface it.
.PHONY: durable-class-hints
durable-class-hints: ## warn if the durable class lacks snapshotLocation/ateomImage
	@snap=$$($(KUBECTL) get agentproviderclasses.agents.x-k8s.io durable -o jsonpath='{.spec.parameters.snapshotLocation}' 2>/dev/null); \
	ateom=$$($(KUBECTL) get agentproviderclasses.agents.x-k8s.io durable -o jsonpath='{.spec.parameters.ateomImage}' 2>/dev/null); \
	if [ -n "$$snap" ]; then \
		echo "  durable: snapshotLocation=$$snap -> AEI auto-creates the ActorTemplate from each app's image."; \
	else \
		echo; \
		echo "  durable WARNING: no snapshotLocation on the 'durable' class, so AEI will NOT auto-create the"; \
		echo "                   ActorTemplate; a durable run then needs a pre-provisioned actor. Set it with:"; \
		echo "    $(KUBECTL) patch agentproviderclasses.agents.x-k8s.io durable --type=merge \\"; \
		echo "      -p '{\"spec\":{\"parameters\":{\"snapshotLocation\":\"gs://<bucket>/aei/\"}}}'"; \
	fi; \
	if [ -z "$$ateom" ]; then \
		echo "  durable NOTE: no ateomImage -> AEI will not create the WorkerPool; provide one yourself"; \
		echo "                (an ate.dev WorkerPool running the substrate ateom-gvisor image, labeled"; \
		echo "                aei.dev/worker-pool=aei so the ActorTemplate selects it)."; \
	fi

# A provider-scoped smoke proves DISPATCH: it asserts the artifact the provider
# created, which is the fastest provider-specific signal. agent-substrate's Await is
# detached (an A2A actor leaves no cluster object to watch), so only a real runtime
# calling /complete finishes one of its runs. agent-sandbox and k8s-job both watch
# their workload, so their runs also finalize on their own once the pod terminates.

.PHONY: agent-sandbox-smoke
agent-sandbox-smoke: agent-sandbox-enable ## dispatch against the isolated class and verify the provider creates a Sandbox
	@$(KUBECTL) -n $(SANDBOX_NS) delete sandboxes.agents.x-k8s.io -l app.kubernetes.io/managed-by=aei --ignore-not-found >/dev/null 2>&1 || true
	@$(KUBECTL) -n $(SAMPLE_NS) delete agentrun $(SANDBOX_RUN) --ignore-not-found >/dev/null 2>&1 || true
	@$(ALLOW_TENANT) isolated $(SAMPLE_NS)
	$(KUBECTL) -n $(SAMPLE_NS) apply -f $(SAMPLES)/agentrun-agent-sandbox.yaml
	@echo "waiting for the agent-sandbox provider to create a Sandbox (dispatch proof)..."
	@for i in $$(seq 1 45); do \
		if [ -n "$$($(KUBECTL) -n $(SANDBOX_NS) get sandboxes.agents.x-k8s.io -l app.kubernetes.io/managed-by=aei -o name 2>/dev/null)" ]; then \
			echo "  Sandbox created — the provider dispatched:"; \
			$(KUBECTL) -n $(SANDBOX_NS) get sandboxes.agents.x-k8s.io -l app.kubernetes.io/managed-by=aei; \
			echo "  NOTE: the run finalizes when the runtime calls /complete, or when"; \
			echo "        the Sandbox's pod terminates (agent-sandbox Await watches it)."; \
			exit 0; \
		fi; \
		if [ "$$($(KUBECTL) -n $(SAMPLE_NS) get agentrun $(SANDBOX_RUN) -o jsonpath='{.status.phase}' 2>/dev/null)" = Failed ]; then \
			echo "  AgentRun/$(SANDBOX_RUN) Failed before a Sandbox appeared:"; \
			$(KUBECTL) -n $(SAMPLE_NS) get agentrun $(SANDBOX_RUN) -o yaml; \
			$(KUBECTL) -n aei-system logs deploy/aei-controller --tail=30; exit 1; \
		fi; \
		sleep 2; \
	done; \
	echo "timed out; is the controller running (make dev-up)? recent logs:"; \
	$(KUBECTL) -n aei-system logs deploy/aei-controller --tail=30; exit 1

.PHONY: agent-substrate-smoke
agent-substrate-smoke: agent-substrate-enable ## dispatch against the durable class and verify the router accepts it (needs full ate)
	@$(KUBECTL) -n $(SAMPLE_NS) delete agentrun $(SUBSTRATE_RUN) --ignore-not-found >/dev/null 2>&1 || true
	@$(ALLOW_TENANT) durable $(SAMPLE_NS)
	$(KUBECTL) -n $(SAMPLE_NS) apply -f $(SAMPLES)/agentrun-agent-substrate.yaml
	@echo "checking the agent-substrate dispatch is accepted (run stays Running, not Failed)..."
	@ok=; for i in $$(seq 1 10); do \
		phase=$$($(KUBECTL) -n $(SAMPLE_NS) get agentrun $(SUBSTRATE_RUN) -o jsonpath='{.status.phase}' 2>/dev/null); \
		if [ "$$phase" = Failed ]; then \
			echo "  AgentRun/$(SUBSTRATE_RUN) Failed — the router rejected dispatch:"; \
			$(KUBECTL) -n $(SAMPLE_NS) get agentrun $(SUBSTRATE_RUN) -o yaml; exit 1; \
		fi; \
		[ "$$phase" = Running ] && ok=1; \
		sleep 2; \
	done; \
	if [ -n "$$ok" ]; then \
		echo "  dispatch accepted — AgentRun/$(SUBSTRATE_RUN) is Running (A2A message sent to the router)."; \
		echo "  NOTE: completion needs a standing actor + a runtime that calls /complete (pull-ticket path)."; \
	else \
		echo "  AgentRun/$(SUBSTRATE_RUN) never reached Running; is the controller up (make dev-up)?"; \
		$(KUBECTL) -n aei-system logs deploy/aei-controller --tail=30; exit 1; \
	fi

## ── tests ─────────────────────────────────────────────────────────────────────

# The Go modules `make test` runs, each with `go test ./...` (the root module
# includes the hack/ helpers' tests).
GO_MODULES ?= . controller providers aeiruntime conformance sdks/go
# The Kubernetes version of the API server and etcd binaries the controller's
# envtest suite starts. `make test` finds them with setup-envtest when it is on PATH,
# else in setup-envtest's default download folder; KUBEBUILDER_ASSETS=<dir>
# overrides both. Without them the controller suite cannot start, so test fails
# and says how to fetch them.
ENVTEST_K8S_VERSION ?= 1.37.0

# test is three steps, so make -n test only prints what they would run: make -n
# runs a line that recurses, so the generated-code sub-make has a line of its own,
# apart from the Go and AKS test commands.
.PHONY: test
test: test-go test-generate test-aks ## run every Go module's tests (controller envtest included), the generated-code check and the AKS script tests
	@echo "all tests passed."

.PHONY: test-go
test-go: ## run every Go module's tests, the controller's envtest suite included
	@assets="$${KUBEBUILDER_ASSETS:-}"; \
	if [ -z "$$assets" ] && command -v setup-envtest >/dev/null 2>&1; then \
		assets=$$(setup-envtest use -i -p path "$(ENVTEST_K8S_VERSION)" 2>/dev/null || true); \
	fi; \
	if [ -z "$$assets" ]; then \
		for d in "$$HOME/Library/Application Support/io.kubebuilder.envtest/k8s" "$${XDG_DATA_HOME:-$$HOME/.local/share}/kubebuilder-envtest/k8s"; do \
			for c in "$$d/$(ENVTEST_K8S_VERSION)"-*; do [ -x "$$c/etcd" ] && { assets="$$c"; break 2; }; done; \
		done; \
	fi; \
	if [ -z "$$assets" ]; then \
		echo "ERROR: no envtest binaries for Kubernetes $(ENVTEST_K8S_VERSION), which the controller suite needs. Fetch them with:"; \
		echo "  go install sigs.k8s.io/controller-runtime/tools/setup-envtest@latest && setup-envtest use $(ENVTEST_K8S_VERSION)"; \
		echo "or set KUBEBUILDER_ASSETS=<dir holding etcd and kube-apiserver>."; \
		exit 1; \
	fi; \
	echo "envtest binaries: $$assets"; \
	failed=; \
	for m in $(GO_MODULES); do \
		echo "── go test $$m"; \
		( cd "$$m" && KUBEBUILDER_ASSETS="$$assets" go test ./... ) || failed="$$failed $$m"; \
	done; \
	if [ -n "$$failed" ]; then echo "FAILED go test in:$$failed"; exit 1; fi

.PHONY: test-generate
test-generate: ## fail if the controller's committed generated code differs from what its Go types generate
	@echo "── controller generated code"
	@$(MAKE) $(CLEAR_PROVIDERS) --no-print-directory -C controller verify-generate

## ── diagnostics ───────────────────────────────────────────────────────────────

.PHONY: status
status: ## show the controller + AEI objects
	-$(KUBECTL) -n aei-system get pods
	-$(KUBECTL) get agentproviderclasses.agents.x-k8s.io
	-$(KUBECTL) get agentrun -A

.PHONY: logs
logs: ## follow the controller logs
	$(KUBECTL) -n aei-system logs deploy/aei-controller -f
