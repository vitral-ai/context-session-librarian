package control

import (
	"context"
	"errors"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
)

const historyPrefixLength = 8

type messageHistoryIndex struct {
	byDirection map[messageDirection]map[string]struct{}
	byAgent     map[string]map[string]struct{}
	byPrefix    map[string]map[string]struct{}
}

func newMessageHistoryIndex() messageHistoryIndex {
	return messageHistoryIndex{
		byDirection: make(map[messageDirection]map[string]struct{}),
		byAgent:     make(map[string]map[string]struct{}),
		byPrefix:    make(map[string]map[string]struct{}),
	}
}

func setHistoryMember(index map[string]map[string]struct{}, key, id string, member bool) {
	if member {
		if index[key] == nil {
			index[key] = make(map[string]struct{})
		}
		index[key][id] = struct{}{}
		return
	}
	delete(index[key], id)
	if len(index[key]) == 0 {
		delete(index, key)
	}
}

func (history messageHistoryIndex) set(id string, direction messageDirection, present bool) {
	if len(id) < historyPrefixLength || (!isRegisteredName(direction.from) && !isRegisteredName(direction.to)) {
		return
	}
	setPairMember(history.byDirection, direction, id, present)
	setHistoryMember(history.byAgent, direction.from, id, present)
	setHistoryMember(history.byAgent, direction.to, id, present)
	setHistoryMember(history.byPrefix, id[:historyPrefixLength], id, present)
}

func (index *messagePairIndex) historyCandidates(caller, peer, prefix string) (map[string]indexedMessage, bool) {
	index.mu.Lock()
	defer index.mu.Unlock()
	if !index.ready {
		return nil, false
	}
	ids := make(map[string]indexedMessage)
	add := func(candidates map[string]struct{}) {
		for id := range candidates {
			ids[id] = index.records[id]
		}
	}
	switch {
	case len(prefix) >= historyPrefixLength:
		for id := range index.history.byPrefix[prefix[:historyPrefixLength]] {
			row := index.records[id]
			if strings.HasPrefix(id, prefix) && (row.direction.from == caller || row.direction.to == caller) {
				ids[id] = row
			}
		}
	case peer != "":
		add(index.history.byDirection[messageDirection{caller, peer}])
		add(index.history.byDirection[messageDirection{peer, caller}])
	default:
		add(index.history.byAgent[caller])
	}
	return ids, true
}

func (s *Service) liveHistory(ctx context.Context, caller, peer, prefix string) ([]messageEntry, error) {
	if s.messageIndex == nil {
		return s.messages(ctx)
	}
	ids, ready := s.messageIndex.historyCandidates(caller, peer, prefix)
	if !ready {
		return s.messages(ctx)
	}
	rows := make([]messageEntry, 0, len(ids))
	for id, observed := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		record, revision, err := readState[messageRecord](ctx, s.state, "message."+id)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			s.messageIndex.forgetMissing(id, observed, true)
			continue
		}
		if err != nil {
			return nil, err
		}
		rows = append(rows, messageEntry{record, revision})
	}
	return rows, nil
}
