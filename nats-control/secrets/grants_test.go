package secrets

import (
	"slices"
	"testing"
	"time"
)

func TestResolveAccessMergesCurrentAssignments(t *testing.T) {
	now := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	past, future := now.Add(-time.Second), now.Add(time.Hour)
	roles := map[string]Role{
		"runner": {Grants: []Grant{{"dev-core", ModeUse}, {"dev-core", ModeCode}}},
		"codes":  {Grants: []Grant{{"dev-acct", ModeCode}}},
		"old":    {Grants: []Grant{{"legacy", ModeUse}}},
	}
	access := resolveAccess(Assignments{Roles: []Assignment{
		{Role: "runner"}, {Role: "codes", Until: &future}, {Role: "old", Until: &past}, {Role: "deleted"},
	}}, roles, now, time.Time{})
	if !slices.Equal(access["dev-core"], []string{ModeCode, ModeUse}) || !slices.Equal(access["dev-acct"], []string{ModeCode}) {
		t.Fatalf("access: %v", access)
	}
	if _, ok := access["legacy"]; ok {
		t.Fatal("expired assignment still grants")
	}
	// The expiry instant itself no longer grants.
	access = resolveAccess(Assignments{Roles: []Assignment{{Role: "codes", Until: &now}}}, roles, now, time.Time{})
	if len(access) != 0 {
		t.Fatalf("assignment at its expiry still grants: %v", access)
	}
	// An assignment older than the identity's current registration is void.
	access = resolveAccess(Assignments{Roles: []Assignment{{Role: "runner", CreatedAt: past}, {Role: "codes", CreatedAt: now}}}, roles, now, now)
	if _, ok := access["dev-core"]; ok || len(access["dev-acct"]) != 1 {
		t.Fatalf("stale assignment still grants: %v", access)
	}
}

func TestAuthorizeRefusals(t *testing.T) {
	access := Access{"dev-acct": {ModeCode}, "dev-admin": {ModeAdmin}}
	secret := func(collections ...string) SecretMeta { return SecretMeta{Name: "x", Collections: collections} }
	if r := access.authorize(secret("other"), ModeUse); r == nil || r.Code != ReasonNotAssigned {
		t.Fatalf("ungranted collection: %v", r)
	}
	if r := access.authorize(secret("dev-acct"), ModeUse); r == nil || r.Code != ReasonWrongMode {
		t.Fatalf("code-only grant used for get: %v", r)
	}
	if r := access.authorize(secret("dev-admin"), ModeUse); r == nil || r.Code != ReasonWrongMode {
		t.Fatalf("admin mode must not imply use: %v", r)
	}
	if r := access.authorize(secret("other", "dev-acct"), ModeCode, ModeUse); r != nil {
		t.Fatalf("grant on one of several collections: %v", r)
	}
}

func TestValidateRole(t *testing.T) {
	if validateRole("uxv-runner-dev", Role{Grants: []Grant{{"dev-uxv-runner-core", ModeUse}}}) != nil {
		t.Fatal("valid role refused")
	}
	for name, role := range map[string]Role{
		"Bad Name": {Grants: []Grant{{"c", ModeUse}}},
		"empty":    {},
		"badmode":  {Grants: []Grant{{"c", "read"}}},
		"badcoll":  {Grants: []Grant{{"C/1", ModeUse}}},
	} {
		if validateRole(name, role) == nil {
			t.Fatalf("accepted %s", name)
		}
	}
}

func TestMetaFromTags(t *testing.T) {
	meta, ok := metaFromTags("dev-google-a-totp", map[string]string{
		"type": "totp", "collections": "dev-a, dev-core,dev-a,BAD/x", "digits": "8",
	})
	if !ok || !slices.Equal(meta.Collections, []string{"dev-a", "dev-core"}) || meta.TOTP.Digits != 8 {
		t.Fatalf("meta: %+v", meta)
	}
	if _, ok := metaFromTags("no-collections", map[string]string{"type": "stored"}); ok {
		t.Fatal("indexed a secret without collections")
	}
	if _, ok := metaFromTags("no-type", map[string]string{"collections": "c"}); ok {
		t.Fatal("indexed a secret without type")
	}
}
