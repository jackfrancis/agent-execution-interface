package aei

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
)

// MaxSessionLength bounds RunSpec.Session in bytes. A session rides the run
// credential (a bearer header) and the broker's /redeem answer, so it is admitted
// only if it fits comfortably in both; conversation ids are far shorter.
const MaxSessionLength = 256

// ValidateSession reports whether session is admissible as RunSpec.Session.
func ValidateSession(session string) error {
	if len(session) > MaxSessionLength {
		return fmt.Errorf("session is %d bytes; the maximum is %d", len(session), MaxSessionLength)
	}
	return nil
}

// sessionScopeVersion prefixes every scope so a derivation can change later
// without a new scope colliding with an old one.
const sessionScopeVersion = "v1:"

// SessionScope binds a caller-chosen session key to the principal that owns it:
// the origin namespace, the origin app and the delegated subject. RunSpec.Session
// is chosen by the dispatching caller, so on its own it names a conversation, not
// an owner; two principals that pick the same session key must never share a
// session's routing. A warm provider keys a per-session actor by this scope rather
// than by the raw session.
//
// The inputs must be the platform's verified values for the run — the namespace
// and app the dispatch was authorized as, and the subject the platform bound into
// the run credential — never values a runtime reads from task metadata. The
// result is opaque: a versioned digest of length-prefixed fields, so no choice of
// field values can make two different owners collide. An empty session has no
// scope ("").
func SessionScope(namespace, app, subject, session string) string {
	if session == "" {
		return ""
	}
	return scopeDigest("owner", namespace, app, subject, session)
}

// WorkingSetScope is the key for state a runtime reuses across runs of a session
// (its working set). It binds what SessionScope binds — the session and its
// owner — plus the run's effective authority: the credential audience and the
// canonical (sorted, de-duplicated) scope set. A turn that runs with less
// authority than the turn that built a working set must not be handed it on a
// warm hit when a cold rebuild would be denied, so runs share a working set only
// when they have the same owner, session, audience and scopes. Empty session ⇒ "".
func WorkingSetScope(namespace, app, subject, audience string, scopes []string, session string) string {
	if session == "" {
		return ""
	}
	canon := slices.Clone(scopes)
	slices.Sort(canon)
	canon = slices.Compact(canon)
	fields := append([]string{namespace, app, subject, session, audience}, canon...)
	return scopeDigest("working-set", fields...)
}

// scopeDigest is a domain-separated SHA-256 over length-prefixed fields.
func scopeDigest(domain string, fields ...string) string {
	h := sha256.New()
	write := func(f string) {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(f)))
		h.Write(n[:])
		h.Write([]byte(f))
	}
	write(domain)
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(fields)))
	h.Write(n[:])
	for _, f := range fields {
		write(f)
	}
	return sessionScopeVersion + hex.EncodeToString(h.Sum(nil))
}

// SessionScope returns the owner-bound scope of this run's session (see the
// package-level SessionScope): its origin namespace, app and delegated subject
// plus its session key. It is "" for a session-less run.
func (s RunSpec) SessionScope() string {
	return SessionScope(s.AppNamespace, s.App, s.Identity.Subject, s.Session)
}
