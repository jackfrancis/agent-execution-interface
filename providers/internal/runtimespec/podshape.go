package runtimespec

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// DefaultRunAsUser is the UID (and GID) a run's container runs as when the class
// names none: the conventional "nonroot" user of distroless images.
const DefaultRunAsUser int64 = 65532

// scratchVolume is the name of the writable emptyDir mounted at ScratchPath when a
// class sets scratchSize.
const (
	scratchVolume = "scratch"
	ScratchPath   = "/tmp"
)

// PodShape is the admin's security and sizing policy for a class's run pods. Every
// run pod meets the Kubernetes Pod Security "restricted" profile whatever the class
// says: it runs as a non-root UID with the runtime's default seccomp profile, no
// privilege escalation and no Linux capabilities. The class chooses the rest.
//
// The zero value is the default: UID DefaultRunAsUser, a writable root filesystem,
// no scratch volume, no requests or limits, and no ServiceAccount token mounted.
type PodShape struct {
	// RunAsUser is the UID and GID the container runs as, at most 2147483647; 0
	// means DefaultRunAsUser (root is not allowed). Class parameter "runAsUser".
	RunAsUser int64
	// ReadOnlyRootFilesystem makes the image's filesystem read-only; pair it with
	// Scratch for somewhere to write. Class parameter "readOnlyRootFilesystem".
	ReadOnlyRootFilesystem bool
	// Scratch, when set, mounts a writable emptyDir of at most this size at
	// ScratchPath (/tmp). Class parameter "scratchSize", e.g. "2Gi".
	Scratch *resource.Quantity
	// Requests and Limits are the container's resources. Class parameters
	// "requests" and "limits", e.g. "cpu=250m,memory=1Gi". Under a VM-isolated
	// RuntimeClass (Kata) the memory limit also sizes the run's VM.
	Requests corev1.ResourceList
	Limits   corev1.ResourceList
	// AutomountServiceAccountToken mounts the pod's ServiceAccount token. The AEI
	// runtime never uses the Kubernetes API, so it is off unless the class sets
	// parameter "automountServiceAccountToken" to "true" (e.g. for a cloud
	// workload identity that reads the projected token).
	AutomountServiceAccountToken bool
}

// ParsePodShape reads a class's pod-shape parameters through param (a class's
// aei.Config.Param). Every one is optional; a malformed value is an error, so a
// typo stops the class from loading instead of every run failing.
func ParsePodShape(param func(string) string) (PodShape, error) {
	var s PodShape
	if v := strings.TrimSpace(param("runAsUser")); v != "" {
		// Kubernetes takes UIDs and GIDs from 0 to 2147483647 (a signed 32-bit int).
		uid, err := strconv.ParseInt(v, 10, 32)
		if err != nil || uid <= 0 {
			return PodShape{}, fmt.Errorf("parameter runAsUser: %q is not a UID from 1 to %d (run pods never run as root)", v, math.MaxInt32)
		}
		s.RunAsUser = uid
	}
	for _, b := range []struct {
		name string
		dst  *bool
	}{
		{"readOnlyRootFilesystem", &s.ReadOnlyRootFilesystem},
		{"automountServiceAccountToken", &s.AutomountServiceAccountToken},
	} {
		switch v := strings.TrimSpace(param(b.name)); v {
		case "", "false":
		case "true":
			*b.dst = true
		default:
			return PodShape{}, fmt.Errorf("parameter %s: %q is not true or false", b.name, v)
		}
	}
	if v := strings.TrimSpace(param("scratchSize")); v != "" {
		q, err := resource.ParseQuantity(v)
		if err != nil || q.Sign() <= 0 {
			return PodShape{}, fmt.Errorf("parameter scratchSize: %q is not a size above 0, e.g. 2Gi", v)
		}
		s.Scratch = &q
	}
	var err error
	if s.Requests, err = parseResources("requests", param("requests")); err != nil {
		return PodShape{}, err
	}
	if s.Limits, err = parseResources("limits", param("limits")); err != nil {
		return PodShape{}, err
	}
	for name, req := range s.Requests {
		if lim, ok := s.Limits[name]; ok && req.Cmp(lim) > 0 {
			return PodShape{}, fmt.Errorf("parameter requests: %s %s is above its limit %s", name, req.String(), lim.String())
		}
	}
	return s, nil
}

// parseResources reads "cpu=250m,memory=1Gi[,ephemeral-storage=2Gi]".
func parseResources(param, v string) (corev1.ResourceList, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return nil, nil
	}
	out := corev1.ResourceList{}
	for _, part := range strings.Split(v, ",") {
		name, val, ok := strings.Cut(strings.TrimSpace(part), "=")
		name, val = strings.TrimSpace(name), strings.TrimSpace(val)
		if !ok || name == "" || val == "" {
			return nil, fmt.Errorf("parameter %s: %q is not name=quantity", param, part)
		}
		switch corev1.ResourceName(name) {
		case corev1.ResourceCPU, corev1.ResourceMemory, corev1.ResourceEphemeralStorage:
		default:
			return nil, fmt.Errorf("parameter %s: unknown resource %q (cpu, memory or ephemeral-storage)", param, name)
		}
		if _, dup := out[corev1.ResourceName(name)]; dup {
			return nil, fmt.Errorf("parameter %s: %s given twice", param, name)
		}
		q, err := resource.ParseQuantity(val)
		if err != nil || q.Sign() <= 0 {
			return nil, fmt.Errorf("parameter %s: %s=%q is not a quantity above 0", param, name, val)
		}
		out[corev1.ResourceName(name)] = q
	}
	return out, nil
}

// uid is the UID the shape runs as.
func (s PodShape) uid() int64 {
	if s.RunAsUser > 0 {
		return s.RunAsUser
	}
	return DefaultRunAsUser
}

// apply puts the shape on a run's pod spec, whose only container is the runtime.
func (s PodShape) apply(ps *corev1.PodSpec) {
	uid := s.uid()
	nonRoot, automount := true, s.AutomountServiceAccountToken
	ps.AutomountServiceAccountToken = &automount
	ps.SecurityContext = &corev1.PodSecurityContext{
		RunAsNonRoot:   &nonRoot,
		RunAsUser:      &uid,
		RunAsGroup:     &uid,
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	escalate, readOnly := false, s.ReadOnlyRootFilesystem
	c := &ps.Containers[0]
	c.SecurityContext = &corev1.SecurityContext{
		AllowPrivilegeEscalation: &escalate,
		ReadOnlyRootFilesystem:   &readOnly,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
	if len(s.Requests) > 0 || len(s.Limits) > 0 {
		c.Resources = corev1.ResourceRequirements{Requests: s.Requests.DeepCopy(), Limits: s.Limits.DeepCopy()}
	}
	if s.Scratch != nil {
		size := s.Scratch.DeepCopy()
		ps.Volumes = append(ps.Volumes, corev1.Volume{
			Name:         scratchVolume,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &size}},
		})
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: scratchVolume, MountPath: ScratchPath})
	}
}
