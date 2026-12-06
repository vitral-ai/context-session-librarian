package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
)

const settledAttachmentBudget = int64(64 * 1024 * 1024)
const settledRecordAllowance = uint64(1024 * 1024)

func settledFileRoot(id string) string { return "settle-file." + id + "." }

// Charge for stored bytes and reserve space for chunk keys and metadata.
func settledFileCost(size int64) int64 {
	return size + (2+(size+maxChunk-1)/maxChunk)*4096
}

// The ordinary object store expires files after 30 days. Reserve space in the
// control-only hold budget before copying any bytes. A durable reservation
// also charges partial copies after cancellation or a restart.
func (s *Service) pinSettledFiles(ctx context.Context, env Envelope) error {
	type pendingFile struct {
		item     attachment
		reserved bool
	}
	var pending []pendingFile
	seen := make(map[string]bool, len(env.Attachments))
	var newCost, writeCost int64
	for _, item := range env.Attachments {
		if seen[item.ID] {
			continue
		}
		seen[item.ID] = true
		root := settledFileRoot(item.ID)
		_, _, err := readState[fileInfo](ctx, s.state, root+"meta")
		if err == nil {
			continue
		}
		if !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		cost := settledFileCost(item.Size)
		reservedCost, _, err := readState[int64](ctx, s.state, root+"reserve")
		reserved := err == nil
		if !reserved && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		if reserved && reservedCost != cost {
			return invalid("held attachment reservation does not match its size")
		}
		if !reserved {
			newCost += cost
		}
		writeCost += cost
		pending = append(pending, pendingFile{item, reserved})
	}
	if err := s.checkSettledStorage(ctx, newCost, writeCost); err != nil {
		return err
	}
	for _, file := range pending {
		root := settledFileRoot(file.item.ID)
		if !file.reserved {
			if err := writeState(ctx, s.state, root+"reserve", settledFileCost(file.item.Size), 0); err != nil {
				return err
			}
		}
		if err := s.pinSettledFile(ctx, file.item, root); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) checkSettledStorage(ctx context.Context, newCost, writeCost int64) error {
	status, err := s.state.Status(ctx)
	if err != nil {
		return err
	}
	budget := settledAttachmentBudget
	if maxBytes := status.Config().MaxBytes; maxBytes > 0 {
		// Held traffic cannot consume the last quarter of the shared
		// control bucket, including an indefinite backlog without files.
		limit := uint64(maxBytes - maxBytes/4)
		needed := uint64(writeCost) + settledRecordAllowance
		if status.Bytes() >= limit || needed > limit-status.Bytes() {
			return invalid("channel hold storage is full; resume or drop held work before sending")
		}
		budget = min(budget, maxBytes/8)
	}
	if newCost == 0 {
		return nil
	}
	keys, err := stateKeys(ctx, s.state, "settle-file.*.reserve")
	if err != nil {
		return err
	}
	for _, key := range keys {
		cost, _, err := readState[int64](ctx, s.state, key)
		if err != nil {
			return err
		}
		if cost <= 0 || cost > budget {
			return invalid("held attachment capacity is exhausted")
		}
		budget -= cost
	}
	if newCost > budget {
		return invalid("held attachment capacity is exhausted; resume or drop held work before sending")
	}
	return nil
}

func (s *Service) pinSettledFile(ctx context.Context, item attachment, root string) error {
	info, err := s.files.GetInfo(ctx, item.ID)
	if err != nil {
		return err
	}
	file, err := readFileInfo(info)
	if err != nil {
		return err
	}
	if file.Size != item.Size || file.Name != item.Name {
		return invalid("held attachment does not match its reservation")
	}
	object, err := s.files.Get(ctx, item.ID)
	if err != nil {
		return err
	}
	defer object.Close()
	for offset := int64(0); offset < file.Size; offset += maxChunk {
		chunk := make([]byte, min(maxChunk, file.Size-offset))
		if _, err := io.ReadFull(object, chunk); err != nil {
			return err
		}
		key := root + strconv.FormatInt(offset, 10)
		if _, err := s.state.Create(ctx, key, chunk); err != nil {
			if !errors.Is(err, jetstream.ErrKeyExists) {
				return err
			}
			existing, err := s.state.Get(ctx, key)
			if err != nil {
				return err
			}
			if !bytes.Equal(existing.Value(), chunk) {
				return errors.New("held attachment chunk differs from its original")
			}
		}
	}
	return writeState(ctx, s.state, root+"meta", file, 0)
}

func (s *Service) restoreSettledFiles(ctx context.Context, env Envelope) error {
	for _, item := range env.Attachments {
		root := settledFileRoot(item.ID)
		file, _, err := readState[fileInfo](ctx, s.state, root+"meta")
		if err != nil {
			return err
		}
		if !file.allows(env.From) || !file.allows(env.To) || file.Name != item.Name || file.Size != item.Size {
			return forbidden("held attachment metadata or access does not match the recipient")
		}
		var buffer bytes.Buffer
		buffer.Grow(int(file.Size))
		for offset := int64(0); offset < file.Size; offset += maxChunk {
			chunk, err := s.state.Get(ctx, root+strconv.FormatInt(offset, 10))
			if err != nil {
				return err
			}
			if int64(len(chunk.Value())) != min(maxChunk, file.Size-offset) {
				return errors.New("held attachment chunk is incomplete")
			}
			buffer.Write(chunk.Value())
		}
		if fmt.Sprintf("%x", sha256.Sum256(buffer.Bytes())) != item.ID {
			return errors.New("held attachment failed integrity verification")
		}
		if _, err := s.files.Put(ctx, objectMeta(item.ID, file), &buffer); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) pruneSettledFiles(ctx context.Context, entries []messageEntry) error {
	keys, err := stateKeys(ctx, s.state, "settle-file.*.*")
	if err != nil || len(keys) == 0 {
		return err
	}
	used := map[string]bool{}
	for _, entry := range entries {
		if entry.record.SettleCreator == "" || entry.record.Sequence != 0 || entry.record.SettleDropped {
			continue
		}
		for _, item := range entry.record.Envelope.Attachments {
			used[settledFileRoot(item.ID)] = true
		}
	}
	// Remove the reservation last. An interrupted prune cannot free the
	// budget while any chunks for that copy still occupy the state bucket.
	slices.Sort(keys)
	for _, key := range keys {
		if root := key[:strings.LastIndexByte(key, '.')+1]; !used[root] {
			if err := s.state.Delete(ctx, key); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
				return err
			}
		}
	}
	return nil
}
