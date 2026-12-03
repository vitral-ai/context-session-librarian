package secrets

import (
	"context"
	"errors"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Vault is the store of secret values. Only the service implements and holds
// it; the Azure implementation reads with the service's managed identity.
type Vault interface {
	// List returns every enabled secret's name and tags, never values.
	List(ctx context.Context) ([]VaultEntry, error)
	// Get returns one secret's current value.
	Get(ctx context.Context, name string) (string, error)
	// Set writes a new version of a secret with its tags.
	Set(ctx context.Context, name, value string, tags map[string]string) error
	// SetTags replaces the tags of a secret's current version.
	SetTags(ctx context.Context, name string, tags map[string]string) error
}

// VaultEntry is one listed secret.
type VaultEntry struct {
	Name string
	Tags map[string]string
}

// ErrVaultNotFound is returned by Get for a secret that does not exist.
var ErrVaultNotFound = errors.New("secret not found in vault")

// Tag keys the service reads (spec section 5) plus TOTP parameters.
var allowedTags = map[string]bool{
	"type": true, "provider": true, "account": true, "step": true, "usage": true,
	"channel": true, "collections": true, "digits": true, "period": true, "algorithm": true,
	"rotate": true, "migrated-from": true,
}

// rotateLocked is the "rotate" tag value of a credential shared with another
// lane: only the owner may rotate it or change the lock.
const rotateLocked = "locked"

var secretName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,126}$`)

// SecretMeta is the indexed context of one secret.
type SecretMeta struct {
	Name        string
	Type        string
	Provider    string
	Account     string
	Step        string
	Usage       string
	Channel     string
	Collections []string
	TOTP        TOTPParams
	Tags        map[string]string
}

func validType(kind string) bool {
	return kind == TypeStored || kind == TypeTOTP || kind == TypeReceived || kind == TypePerson
}

// metaFromTags builds the index entry. Secrets without a valid type or with no
// collection are not indexed: nobody can be granted them.
func metaFromTags(name string, tags map[string]string) (SecretMeta, bool) {
	meta := SecretMeta{
		Name: name, Type: tags["type"], Provider: tags["provider"], Account: tags["account"],
		Step: tags["step"], Usage: tags["usage"], Channel: tags["channel"], Tags: tags,
	}
	if !secretName.MatchString(name) || !validType(meta.Type) {
		return meta, false
	}
	meta.Collections = splitCollections(tags["collections"])
	if len(meta.Collections) == 0 {
		return meta, false
	}
	meta.TOTP.Digits, _ = strconv.Atoi(tags["digits"])
	meta.TOTP.Period, _ = strconv.Atoi(tags["period"])
	meta.TOTP.Algorithm = tags["algorithm"]
	return meta, true
}

func splitCollections(raw string) []string {
	var collections []string
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if collectionName.MatchString(part) && !contains(collections, part) {
			collections = append(collections, part)
		}
	}
	sort.Strings(collections)
	return collections
}

func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// validateTags checks ingestion tags before they reach the vault.
func validateTags(tags map[string]string) *Refusal {
	for key, value := range tags {
		if !allowedTags[key] || len(value) > 256 {
			return refuse(ReasonBadRequest, "unsupported tag %q", key)
		}
	}
	if !validType(tags["type"]) {
		return refuse(ReasonBadRequest, "tag type must be stored, totp, received or person")
	}
	if len(splitCollections(tags["collections"])) == 0 {
		return refuse(ReasonBadRequest, "tag collections must name at least one collection")
	}
	if rotate, ok := tags["rotate"]; ok && rotate != rotateLocked {
		return refuse(ReasonBadRequest, "tag rotate may only be %q", rotateLocked)
	}
	return nil
}

// index is the in-memory tag index of the vault.
type index struct {
	mu      sync.RWMutex
	secrets map[string]SecretMeta
	loaded  time.Time
}

func (x *index) lookup(name string) (SecretMeta, bool, bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	meta, ok := x.secrets[name]
	return meta, ok, !x.loaded.IsZero()
}

func (x *index) all() ([]SecretMeta, bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	list := make([]SecretMeta, 0, len(x.secrets))
	for _, meta := range x.secrets {
		list = append(list, meta)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list, !x.loaded.IsZero()
}

func (x *index) refresh(ctx context.Context, vault Vault, now time.Time) (int, error) {
	entries, err := vault.List(ctx)
	if err != nil {
		return 0, err
	}
	secrets := make(map[string]SecretMeta, len(entries))
	for _, entry := range entries {
		if meta, ok := metaFromTags(entry.Name, entry.Tags); ok {
			secrets[entry.Name] = meta
		}
	}
	x.mu.Lock()
	x.secrets, x.loaded = secrets, now
	x.mu.Unlock()
	return len(secrets), nil
}
