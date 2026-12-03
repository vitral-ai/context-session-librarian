package secrets

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"sort"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Grant is one (collection, mode) pair of a role.
type Grant struct {
	Collection string `json:"collection"`
	Mode       string `json:"mode"`
}

// Role is stored at role.<name> in CSL_SECRETS.
type Role struct {
	Grants                []Grant `json:"grants"`
	CoordinatorAssignable bool    `json:"coordinator_assignable,omitempty"`
	// AssignsRoles makes the role a role assigner: its holder may list roles
	// and assignments and assign or remove existing roles for other
	// identities, except role-assigner roles. Only the owner defines it.
	AssignsRoles bool `json:"assigns_roles,omitempty"`
}

// assignerKey marks role-assigner power in a resolved Access. It can never be
// a collection name, so no secret matches it.
// It carries modeAssign, which no grant can hold, so no admin check sees it.
const (
	assignerKey = "*assign"
	modeAssign  = "assign"
)

// Assignment is one role held by an identity. Standing unless Until is set.
type Assignment struct {
	Role      string     `json:"role"`
	Until     *time.Time `json:"until,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
}

// Assignments is stored at assign.<identity> in CSL_SECRETS.
type Assignments struct {
	Roles []Assignment `json:"roles"`
}

var (
	roleName       = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	collectionName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,126}$`)
)

func validMode(mode string) bool {
	return mode == ModeUse || mode == ModeCode || mode == ModeAdmin
}

func validateRole(name string, role Role) error {
	if !roleName.MatchString(name) {
		return refuse(ReasonBadRequest, "invalid role name")
	}
	if (len(role.Grants) == 0 && !role.AssignsRoles) || len(role.Grants) > 256 {
		return refuse(ReasonBadRequest, "a role needs 1 to 256 grants")
	}
	if role.AssignsRoles && role.CoordinatorAssignable {
		return refuse(ReasonBadRequest, "a role-assigner role is never coordinator-assignable")
	}
	for _, grant := range role.Grants {
		if !collectionName.MatchString(grant.Collection) || !validMode(grant.Mode) {
			return refuse(ReasonBadRequest, "invalid grant")
		}
	}
	return nil
}

// Access is the resolved set of modes per collection for one identity.
type Access map[string][]string

// resolveAccess merges every current assignment's role grants. Expired
// assignments, missing roles and assignments made before the identity's
// current registration (an earlier agent with the same name) grant nothing.
func resolveAccess(assignments Assignments, roles map[string]Role, now, registeredAt time.Time) Access {
	access := Access{}
	for _, assignment := range assignments.Roles {
		if assignment.Until != nil && !now.Before(*assignment.Until) {
			continue
		}
		if !registeredAt.IsZero() && assignment.CreatedAt.Before(registeredAt) {
			continue
		}
		role, ok := roles[assignment.Role]
		if !ok {
			continue
		}
		if role.AssignsRoles {
			access[assignerKey] = []string{modeAssign}
		}
		for _, grant := range role.Grants {
			if !slices.Contains(access[grant.Collection], grant.Mode) {
				access[grant.Collection] = append(access[grant.Collection], grant.Mode)
			}
		}
	}
	for collection := range access {
		sort.Strings(access[collection])
	}
	return access
}

// modesFor returns the modes the identity has on any of the collections.
func (a Access) modesFor(collections []string) []string {
	var modes []string
	for _, collection := range collections {
		for _, mode := range a[collection] {
			if !slices.Contains(modes, mode) {
				modes = append(modes, mode)
			}
		}
	}
	sort.Strings(modes)
	return modes
}

// authorize decides whether an op on a secret is allowed. need lists the
// acceptable modes; any one suffices.
func (a Access) authorize(secret SecretMeta, need ...string) *Refusal {
	modes := a.modesFor(secret.Collections)
	if len(modes) == 0 {
		return refuse(ReasonNotAssigned, "no current assignment grants this secret")
	}
	for _, mode := range need {
		if slices.Contains(modes, mode) {
			return nil
		}
	}
	return refuse(ReasonWrongMode, "assignment does not grant mode %s", need[0])
}

// grantStore reads and writes roles and assignments in CSL_SECRETS.
type grantStore struct {
	kv jetstream.KeyValue
}

func (g grantStore) role(ctx context.Context, name string) (Role, uint64, error) {
	var role Role
	entry, err := g.kv.Get(ctx, "role."+name)
	if err != nil {
		return role, 0, err
	}
	return role, entry.Revision(), json.Unmarshal(entry.Value(), &role)
}

func (g grantStore) assignments(ctx context.Context, identity string) (Assignments, uint64, error) {
	var assignments Assignments
	entry, err := g.kv.Get(ctx, "assign."+identity)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return assignments, 0, nil
	}
	if err != nil {
		return assignments, 0, err
	}
	return assignments, entry.Revision(), json.Unmarshal(entry.Value(), &assignments)
}

// access resolves the identity's access at request time, so a revoked
// assignment or deleted role takes effect at the next request.
func (g grantStore) access(ctx context.Context, identity string, now, registeredAt time.Time) (Access, error) {
	assignments, _, err := g.assignments(ctx, identity)
	if err != nil {
		return nil, err
	}
	roles := map[string]Role{}
	for _, assignment := range assignments.Roles {
		if _, seen := roles[assignment.Role]; seen {
			continue
		}
		role, _, err := g.role(ctx, assignment.Role)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		roles[assignment.Role] = role
	}
	return resolveAccess(assignments, roles, now, registeredAt), nil
}

func (g grantStore) roleNames(ctx context.Context) ([]string, error) {
	return g.keys(ctx, "role.*", "role.")
}

func (g grantStore) assignedIdentities(ctx context.Context) ([]string, error) {
	return g.keys(ctx, "assign.*", "assign.")
}

func (g grantStore) keys(ctx context.Context, filter, prefix string) ([]string, error) {
	list, err := g.kv.ListKeysFiltered(ctx, filter)
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer list.Stop()
	var names []string
	for key := range list.Keys() {
		names = append(names, key[len(prefix):])
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sort.Strings(names)
	return names, nil
}

func (g grantStore) write(ctx context.Context, key string, value any, revision uint64) error {
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if revision == 0 {
		_, err = g.kv.Create(ctx, key, body)
	} else {
		_, err = g.kv.Update(ctx, key, body, revision)
	}
	return err
}
