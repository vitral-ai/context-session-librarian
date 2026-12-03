package control

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeIssuer serves a JWKS and signs GitHub-shaped tokens with a test key.
type fakeIssuer struct {
	key     *rsa.PrivateKey
	kid     string
	server  *httptest.Server
	fetches atomic.Int32
}

func newFakeIssuer(t *testing.T) *fakeIssuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	issuer := &fakeIssuer{key: key, kid: "test-key"}
	issuer.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		issuer.fetches.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "kid": issuer.kid, "alg": "RS256",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}})
	}))
	t.Cleanup(issuer.server.Close)
	return issuer
}

func (f *fakeIssuer) verifier(now time.Time) *OIDCVerifier {
	return &OIDCVerifier{Issuer: GitHubOIDCIssuer, JWKSURL: f.server.URL, Client: f.server.Client(),
		Clock: func() time.Time { return now }}
}

func (f *fakeIssuer) sign(t *testing.T, kid string, claims map[string]any) string {
	t.Helper()
	segment := func(value any) string {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	input := segment(map[string]string{"alg": "RS256", "typ": "JWT", "kid": kid}) + "." + segment(claims)
	digest := sha256.Sum256([]byte(input))
	signature, err := rsa.SignPKCS1v15(rand.Reader, f.key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func githubTokenClaims(now time.Time) map[string]any {
	return map[string]any{
		"iss": GitHubOIDCIssuer, "aud": "csl-vi", "iat": now.Unix(), "nbf": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
		"repository": "vitral-ai/uxv", "environment": "dev",
		"job_workflow_ref": "vitral-ai/uxv/.github/workflows/slot.yml@refs/heads/main", "sub": "repo:vitral-ai/uxv:environment:dev",
		"jti": randomID(), "repository_id": "1001", "repository_owner_id": "2002",
	}
}

func TestOIDCVerifierChecksSignatureIssuerAudienceAndWindow(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	issuer := newFakeIssuer(t)
	verifier := issuer.verifier(now)
	ctx := context.Background()
	claims, err := verifier.Verify(ctx, issuer.sign(t, issuer.kid, githubTokenClaims(now)), "csl-vi")
	if err != nil || claims.Repository != "vitral-ai/uxv" || claims.Environment != "dev" {
		t.Fatalf("valid token refused: %v %+v", err, claims)
	}
	bad := func(label string, token, audience string) {
		t.Helper()
		if _, err := verifier.Verify(ctx, token, audience); err == nil {
			t.Fatalf("%s accepted", label)
		} else if strings.Contains(err.Error(), token) {
			t.Fatalf("%s error echoes the token", label)
		}
	}
	bad("wrong audience", issuer.sign(t, issuer.kid, githubTokenClaims(now)), "other")
	bad("empty audience", issuer.sign(t, issuer.kid, githubTokenClaims(now)), "")
	for field, value := range map[string]any{
		"iss": "https://evil.example", "exp": now.Add(-2 * time.Minute).Unix(), "nbf": now.Add(5 * time.Minute).Unix(),
		"iat": now.Add(5 * time.Minute).Unix(),
	} {
		changed := githubTokenClaims(now)
		changed[field] = value
		bad("bad "+field, issuer.sign(t, issuer.kid, changed), "csl-vi")
	}
	missingExp := githubTokenClaims(now)
	delete(missingExp, "exp")
	bad("no exp", issuer.sign(t, issuer.kid, missingExp), "csl-vi")
	valid := issuer.sign(t, issuer.kid, githubTokenClaims(now))
	parts := strings.Split(valid, ".")
	tampered := githubTokenClaims(now)
	tampered["repository"] = "attacker/repo"
	raw, _ := json.Marshal(tampered)
	bad("tampered claims", parts[0]+"."+base64.RawURLEncoding.EncodeToString(raw)+"."+parts[2], "csl-vi")
	none := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","kid":"test-key"}`))
	bad("alg none", none+"."+parts[1]+".", "csl-vi")
	bad("malformed", "not-a-token", "csl-vi")
	// An unknown key id refetches at most once a minute.
	fetches := issuer.fetches.Load()
	bad("unknown kid", issuer.sign(t, "other-key", githubTokenClaims(now)), "csl-vi")
	bad("unknown kid again", issuer.sign(t, "other-key", githubTokenClaims(now)), "csl-vi")
	if got := issuer.fetches.Load() - fetches; got > 1 {
		t.Fatalf("unknown key ids fetched the JWKS %d times within a minute", got)
	}
}
