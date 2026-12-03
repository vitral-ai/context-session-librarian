package control

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// GitHubOIDCIssuer is the token issuer of GitHub Actions.
const GitHubOIDCIssuer = "https://token.actions.githubusercontent.com"

// oidcSkew tolerates small clock differences on exp, nbf and iat.
const oidcSkew = time.Minute

// githubClaims are the GitHub Actions OIDC claims a runtime binding checks.
type githubClaims struct {
	Issuer         string          `json:"iss"`
	Audience       json.RawMessage `json:"aud"`
	Expires        int64           `json:"exp"`
	NotBefore      int64           `json:"nbf"`
	IssuedAt       int64           `json:"iat"`
	Repository     string          `json:"repository"`
	Environment    string          `json:"environment"`
	JobWorkflowRef string          `json:"job_workflow_ref"`
	Subject        string          `json:"sub"`
	ID             string          `json:"jti"`
	RepositoryID   string          `json:"repository_id"`
	OwnerID        string          `json:"repository_owner_id"`
}

func (c githubClaims) audiences() []string {
	var one string
	if json.Unmarshal(c.Audience, &one) == nil {
		return []string{one}
	}
	var many []string
	_ = json.Unmarshal(c.Audience, &many)
	return many
}

// OIDCVerifier checks RS256 tokens of one issuer against its published JWKS.
// Keys are cached and refetched when an unknown key id appears, at most once
// per minute.
type OIDCVerifier struct {
	Issuer  string
	JWKSURL string
	Client  *http.Client
	Clock   func() time.Time

	mu      sync.Mutex
	keys    map[string]*rsa.PublicKey
	fetched time.Time
}

// NewGitHubOIDCVerifier verifies GitHub Actions tokens.
func NewGitHubOIDCVerifier() *OIDCVerifier {
	return &OIDCVerifier{Issuer: GitHubOIDCIssuer, JWKSURL: GitHubOIDCIssuer + "/.well-known/jwks",
		Client: &http.Client{Timeout: 5 * time.Second}}
}

func (v *OIDCVerifier) now() time.Time {
	if v.Clock != nil {
		return v.Clock()
	}
	return time.Now()
}

// Verify checks the signature, issuer, audience and validity window, and
// returns the claims. Errors never include the token.
func (v *OIDCVerifier) Verify(ctx context.Context, token, audience string) (githubClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return githubClaims{}, errors.New("malformed token")
	}
	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := decodeSegment(parts[0], &header); err != nil || header.Alg != "RS256" || header.Kid == "" {
		return githubClaims{}, errors.New("unsupported token header")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return githubClaims{}, errors.New("malformed signature")
	}
	key, err := v.key(ctx, header.Kid)
	if err != nil {
		return githubClaims{}, err
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature) != nil {
		return githubClaims{}, errors.New("bad token signature")
	}
	var claims githubClaims
	if err := decodeSegment(parts[1], &claims); err != nil {
		return githubClaims{}, errors.New("malformed token claims")
	}
	now := v.now()
	switch {
	case claims.Issuer != v.Issuer:
		return githubClaims{}, errors.New("wrong token issuer")
	case audience == "" || !slices.Contains(claims.audiences(), audience):
		return githubClaims{}, errors.New("wrong token audience")
	case claims.Expires == 0 || now.After(time.Unix(claims.Expires, 0).Add(oidcSkew)):
		return githubClaims{}, errors.New("token expired")
	case claims.NotBefore != 0 && now.Add(oidcSkew).Before(time.Unix(claims.NotBefore, 0)):
		return githubClaims{}, errors.New("token not yet valid")
	case claims.IssuedAt != 0 && now.Add(oidcSkew).Before(time.Unix(claims.IssuedAt, 0)):
		return githubClaims{}, errors.New("token issued in the future")
	}
	return claims, nil
}

func decodeSegment(segment string, target any) error {
	raw, err := base64.RawURLEncoding.DecodeString(segment)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, target)
}

func (v *OIDCVerifier) key(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if key := v.keys[kid]; key != nil {
		return key, nil
	}
	if !v.fetched.IsZero() && v.now().Sub(v.fetched) < time.Minute {
		return nil, errors.New("unknown token key")
	}
	keys, err := v.fetch(ctx)
	v.fetched = v.now()
	if err != nil {
		return nil, err
	}
	v.keys = keys
	if key := keys[kid]; key != nil {
		return key, nil
	}
	return nil, errors.New("unknown token key")
}

func (v *OIDCVerifier) fetch(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, v.JWKSURL, nil)
	if err != nil {
		return nil, err
	}
	response, err := v.Client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("fetch issuer keys: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch issuer keys: HTTP %d", response.StatusCode)
	}
	var set struct {
		Keys []struct {
			Kty string `json:"kty"`
			Kid string `json:"kid"`
			N   string `json:"n"`
			E   string `json:"e"`
		} `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&set); err != nil {
		return nil, fmt.Errorf("decode issuer keys: %w", err)
	}
	keys := map[string]*rsa.PublicKey{}
	for _, jwk := range set.Keys {
		if jwk.Kty != "RSA" || jwk.Kid == "" {
			continue
		}
		n, errN := base64.RawURLEncoding.DecodeString(jwk.N)
		e, errE := base64.RawURLEncoding.DecodeString(jwk.E)
		if errN != nil || errE != nil || len(e) == 0 || len(e) > 4 {
			continue
		}
		exponent := int(new(big.Int).SetBytes(e).Int64())
		key := &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: exponent}
		if key.N.BitLen() < 2048 {
			continue
		}
		keys[jwk.Kid] = key
	}
	return keys, nil
}
