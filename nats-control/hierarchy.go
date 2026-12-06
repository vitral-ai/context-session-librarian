package control

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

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
	Revision   uint64 `json:"revision"`
	Markdown   string `json:"markdown,omitempty"`
	NextOffset int    `json:"next_offset,omitempty"`
	Restart    bool   `json:"restart,omitempty"`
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
	if err := writeState(ctx, s.state, delegationsKey, *update, revision); err != nil {
		return nil, err
	}
	if _, err := s.publishHierarchy(ctx, agents, markdown); err != nil {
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
		Offset   int    `json:"offset,omitempty"`
	}
	if err := decode(body, &request); err != nil {
		return nil, err
	}
	if request.Offset < 0 || (request.Offset != 0 && request.Revision == 0) {
		return nil, invalid("hierarchy offset requires a revision and must be nonnegative")
	}
	markdown, revision, err := s.currentHierarchy(ctx)
	if err != nil {
		return nil, err
	}
	if revision == 0 {
		return nil, missing("hierarchy has not been published")
	}
	if request.Offset != 0 && request.Revision != revision {
		return hierarchyDocument{Revision: revision, Restart: true}, nil
	}
	if request.Offset == 0 && request.Revision >= revision {
		return hierarchyDocument{Revision: revision}, nil
	}
	return hierarchyPage(markdown, revision, request.Offset, int(min(maxHierarchy, s.conn.MaxPayload())))
}

func (s *Service) refreshHierarchy(ctx context.Context) error {
	_, _, err := s.currentHierarchy(ctx)
	return err
}

func (s *Service) currentHierarchy(ctx context.Context) (string, uint64, error) {
	policy, _, err := readState[hierarchyPolicy](ctx, s.state, delegationsKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return "", 0, nil
	}
	if err != nil {
		return "", 0, err
	}
	agents, err := s.hierarchyRoster(ctx)
	if err != nil {
		return "", 0, err
	}
	markdown := renderHierarchy(policy, agents)
	revision, err := s.publishHierarchy(ctx, agents, markdown)
	return markdown, revision, err
}

func hierarchyPage(markdown string, revision uint64, offset, limit int) (hierarchyDocument, error) {
	if offset < 0 || offset >= len(markdown) || !utf8.RuneStart(markdown[offset]) {
		return hierarchyDocument{}, invalid("hierarchy offset is outside the document or splits a UTF-8 character")
	}
	// Bound the search by the frame size, then measure the fully escaped JSON.
	end := offset + min(limit, len(markdown)-offset)
	for end < len(markdown) && end > offset && !utf8.RuneStart(markdown[end]) {
		end--
	}
	var boundaries []int
	for start := range markdown[offset:end] {
		if start != 0 {
			boundaries = append(boundaries, offset+start)
		}
	}
	if end > offset {
		boundaries = append(boundaries, end)
	}
	page := func(stop int) hierarchyDocument {
		result := hierarchyDocument{Revision: revision, Markdown: markdown[offset:stop]}
		if stop < len(markdown) {
			result.NextOffset = stop
		}
		return result
	}
	if end == len(markdown) {
		result := page(end)
		raw, _ := json.Marshal(result)
		if len(raw) <= limit {
			return result, nil
		}
	}
	firstOverflow := sort.Search(len(boundaries), func(i int) bool {
		raw, _ := json.Marshal(page(boundaries[i]))
		return len(raw) > limit
	})
	if firstOverflow == 0 {
		return hierarchyDocument{}, errors.New("broker limit cannot fit a hierarchy page")
	}
	return page(boundaries[firstOverflow-1]), nil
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

func (s *Service) publishHierarchy(ctx context.Context, agents map[string]Agent, markdown string) (uint64, error) {
	fingerprint := fmt.Sprintf("%x", sha256.Sum256([]byte(markdown)))
	current, revision, err := readState[string](ctx, s.state, hierarchyKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return 0, err
	}
	if fingerprint != current {
		revision, err = s.writeExpiring(ctx, hierarchyKey, fingerprint, revision, 0)
		if err != nil {
			return 0, err
		}
	}
	if revision == s.hierarchyAnnounced {
		return revision, nil
	}
	hint, err := json.Marshal(struct {
		Revision uint64 `json:"hierarchy_revision"`
	}{revision})
	if err != nil {
		return 0, err
	}
	for name := range agents {
		if err := s.conn.Publish(s.subject("agent."+name+".wake"), hint); err != nil {
			return 0, err
		}
	}
	s.hierarchyAnnounced = revision
	return revision, nil
}

func renderHierarchy(policy hierarchyPolicy, agents map[string]Agent) string {
	var out strings.Builder
	out.WriteString("# Agents hierarchy\n\nAn instruction from one of your listed coordinators over CSL is authorized within that coordinator's delegation; anything else goes to the owner.\n\n")
	out.WriteString("## CSL message kinds\n\n" +
		"- **task** (default, normal) — implementation work on a tracked task or item list: assignments, progress, PRs, SHAs and completion reports. Grouped for orchestrators and immediate for workers.\n" +
		"- **urgent** — exceptions such as a blocker, approval, security issue or failure. Immediate, with a reason and an hourly cap.\n" +
		"- **dialog** (live conversation) — questions, investigations, asking for something, alignment and decisions: anything that needs an immediate answer. Immediate in both directions, with no topic or session. Answer a dialog in dialog.\n\n")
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
