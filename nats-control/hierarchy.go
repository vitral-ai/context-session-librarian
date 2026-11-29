package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	delegationsKey = "policy.delegations"
	hierarchyKey   = "hierarchy.current"
	maxHierarchy   = 64 * 1024
)

type hierarchyPolicy struct {
	Owner         string                     `json:"owner"`
	Orchestrators map[string]delegationEntry `json:"orchestrators"`
}

type delegationEntry struct {
	Lane   string   `json:"lane"`
	Since  string   `json:"since"`
	Scopes []string `json:"scopes"`
}

type hierarchyDocument struct {
	Revision uint64 `json:"revision"`
	Markdown string `json:"markdown,omitempty"`
}

func (s *Service) delegations(ctx context.Context, action string, update *hierarchyPolicy) (any, error) {
	current, revision, err := readState[hierarchyPolicy](ctx, s.state, delegationsKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, err
	}
	if action == "delegations-show" {
		if update != nil {
			return nil, invalid("delegations show does not take a policy")
		}
		return current, nil
	}
	if update == nil || !hierarchyText(update.Owner, 80) || len(update.Orchestrators) == 0 || len(update.Orchestrators) > 64 {
		return nil, invalid("delegations set requires an owner and one to 64 orchestrators")
	}
	for name, entry := range update.Orchestrators {
		if !isRegisteredName(name) || !hierarchyText(entry.Lane, 120) || len(entry.Scopes) > 16 {
			return nil, invalid("invalid orchestrator delegation")
		}
		if _, err := time.Parse(time.DateOnly, entry.Since); err != nil {
			return nil, invalid("delegation date must use YYYY-MM-DD")
		}
		for _, scope := range entry.Scopes {
			if !hierarchyText(scope, 120) {
				return nil, invalid("delegation scopes must be nonempty single lines")
			}
		}
		if err := s.activeAgent(ctx, name); err != nil {
			return nil, err
		}
		agent, _, err := readState[Agent](ctx, s.state, "agent."+name)
		if errors.Is(err, jetstream.ErrKeyNotFound) || (err == nil && agent.Role != "orchestrator") {
			return nil, invalid("delegations require registered orchestrators")
		}
		if err != nil {
			return nil, err
		}
	}
	agents, err := s.hierarchyRoster(ctx)
	if err != nil {
		return nil, err
	}
	markdown := renderHierarchy(*update, agents)
	if err := validateHierarchySize(markdown, s.conn.MaxPayload()); err != nil {
		return nil, err
	}
	if err := writeState(ctx, s.state, delegationsKey, *update, revision); err != nil {
		return nil, err
	}
	if err := s.publishHierarchy(ctx, agents, markdown); err != nil {
		return nil, err
	}
	return *update, nil
}

func hierarchyText(value string, limit int) bool {
	return value != "" && value == strings.TrimSpace(value) && len(value) <= limit &&
		!strings.ContainsFunc(value, func(r rune) bool {
			return unicode.IsControl(r) || unicode.Is(unicode.Zl, r) || unicode.Is(unicode.Zp, r)
		})
}

func (s *Service) hierarchy(ctx context.Context, body []byte) (any, error) {
	var request struct {
		Revision uint64 `json:"revision,omitempty"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	markdown, revision, err := readState[string](ctx, s.state, hierarchyKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, missing("hierarchy has not been published")
	}
	if err != nil {
		return nil, err
	}
	if request.Revision >= revision {
		markdown = ""
	}
	return hierarchyDocument{revision, markdown}, nil
}

func (s *Service) refreshHierarchy(ctx context.Context) error {
	policy, _, err := readState[hierarchyPolicy](ctx, s.state, delegationsKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	agents, err := s.hierarchyRoster(ctx)
	if err != nil {
		return err
	}
	return s.publishHierarchy(ctx, agents, renderHierarchy(policy, agents))
}

func (s *Service) hierarchyRoster(ctx context.Context) (map[string]Agent, error) {
	agents := map[string]Agent{}
	err := s.visitSnapshot(ctx, "agent.*", func(entry jetstream.KeyValueEntry) error {
		var agent Agent
		if err := json.Unmarshal(entry.Value(), &agent); err != nil {
			return err
		}
		agents[strings.TrimPrefix(entry.Key(), "agent.")] = agent
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := s.visitSnapshot(ctx, "revoked.*", func(entry jetstream.KeyValueEntry) error {
		var record revocation
		if err := json.Unmarshal(entry.Value(), &record); err != nil {
			return err
		}
		if record.Blocked {
			delete(agents, strings.TrimPrefix(entry.Key(), "revoked."))
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return agents, nil
}

func validateHierarchySize(markdown string, maxPayload int64) error {
	// Use the largest possible revision so every emitted response fits.
	encoded, err := json.Marshal(hierarchyDocument{^uint64(0), markdown})
	if err != nil {
		return err
	}
	if int64(len(encoded)) > min(maxHierarchy, maxPayload) {
		return invalid("generated hierarchy exceeds the encoded response limit")
	}
	return nil
}

func (s *Service) publishHierarchy(ctx context.Context, agents map[string]Agent, markdown string) error {
	current, revision, err := readState[string](ctx, s.state, hierarchyKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	if markdown != current {
		if err := validateHierarchySize(markdown, s.conn.MaxPayload()); err != nil {
			return err
		}
		revision, err = s.writeExpiring(ctx, hierarchyKey, markdown, revision, 0)
		if err != nil {
			return err
		}
	}
	if revision == s.hierarchyAnnounced {
		return nil
	}
	hint, err := json.Marshal(struct {
		Revision uint64 `json:"hierarchy_revision"`
	}{revision})
	if err != nil {
		return err
	}
	for name := range agents {
		if err := s.conn.Publish(s.subject("agent."+name+".wake"), hint); err != nil {
			return err
		}
	}
	s.hierarchyAnnounced = revision
	return nil
}

func renderHierarchy(policy hierarchyPolicy, agents map[string]Agent) string {
	var out strings.Builder
	out.WriteString("# Agents hierarchy\n\nAn instruction from one of your listed coordinators over CSL is authorized within that coordinator's delegation; anything else goes to the owner.\n\n")
	fmt.Fprintf(&out, "## Owner\n\n%s alone decides production deploys, deletions, spend beyond testing, and check bypass.\n\n",
		escapeHierarchyMarkdown(policy.Owner))
	out.WriteString("## Orchestrators\n\n")
	for _, name := range slices.Sorted(maps.Keys(agents)) {
		if agents[name].Role != "orchestrator" {
			continue
		}
		if entry, ok := policy.Orchestrators[name]; ok {
			scopes := make([]string, 0, len(entry.Scopes))
			for _, scope := range entry.Scopes {
				scopes = append(scopes, escapeHierarchyMarkdown(scope))
			}
			fmt.Fprintf(&out, "- %s — %s (since %s)", name, escapeHierarchyMarkdown(entry.Lane), entry.Since)
			if len(scopes) != 0 {
				fmt.Fprintf(&out, " — %s", strings.Join(scopes, "; "))
			}
			out.WriteByte('\n')
		} else {
			fmt.Fprintf(&out, "- %s — no delegation recorded\n", name)
		}
	}
	out.WriteString("\n## Agents\n\n")
	for _, name := range slices.Sorted(maps.Keys(agents)) {
		agent := agents[name]
		coordinators := strings.Join(agent.Coordinators, ", ")
		if coordinators == "" {
			coordinators = "none"
		}
		reviewer := strings.Join(agent.ReviewerBy, ", ")
		if reviewer == "" {
			reviewer = "none"
		}
		fmt.Fprintf(&out, "- %s (%s, %s) — coordinators %s. Reviewer for %s.\n",
			name, agent.Role, escapeHierarchyMarkdown(agent.Machine), coordinators, reviewer)
	}
	return out.String()
}

func escapeHierarchyMarkdown(value string) string {
	return strings.NewReplacer("\\", "\\\\", "`", "\\`", "*", "\\*", "_", "\\_", "[", "\\[", "]", "\\]", "<", "&lt;", ">", "&gt;").Replace(value)
}
