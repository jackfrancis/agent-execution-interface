package aei

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
)

// sessionScopeVersion prefixes every session scope so the derivation can change
// later without a new scope colliding with an old one.
const sessionScopeVersion = "v1:"

// SessionScope binds a caller-chosen session key to the principal that owns it:
// the origin namespace, the origin app, and the delegated subject. RunSpec.Session
// is chosen by the dispatching caller, so on its own it names a conversation, not
// an owner; two principals that pick the same session key must never share a
// session's routing or its runtime working set. Every consumer that keys state by
// a session (a warm provider's per-session actor, the runtime SDK's working-set
// cache) keys it by this scope instead of the raw session.
//
// The inputs must be the platform's verified values for the run — the namespace
// and app the dispatch was authorized as, and the subject the platform bound into
// the run credential — never values a runtime reads from task metadata. The
// result is opaque: a versioned hex digest of the length-prefixed fields, so no
// choice of field values can make two different owners collide. An empty session
// has no scope ("").
//
// Sharing one working set among several principals is therefore never implicit:
// runs share a scope only when the platform dispatched them as the same
// namespace, app and subject.
func SessionScope(namespace, app, subject, session string) string {
	if session == "" {
		return ""
	}
	h := sha256.New()
	for _, f := range []string{namespace, app, subject, session} {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(f)))
		h.Write(n[:])
		h.Write([]byte(f))
	}
	return sessionScopeVersion + hex.EncodeToString(h.Sum(nil))
}

// SessionScope returns the owner-bound scope of this run's session (see the
// package-level SessionScope): its origin namespace, app and delegated subject
// plus its session key. It is "" for a session-less run.
func (s RunSpec) SessionScope() string {
	return SessionScope(s.AppNamespace, s.App, s.Identity.Subject, s.Session)
}
