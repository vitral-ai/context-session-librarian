package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
)

func settledFileRoot(id string) string { return "settle-file." + id + "." }

// The ordinary object store expires files after 30 days. Keep an exact
// control-only copy in the non-expiring state bucket while any hold refers
// to the attachment. The manifest is committed after all chunks are durable.
func (s *Service) pinSettledFiles(ctx context.Context, env Envelope) error {
	for _, item := range env.Attachments {
		root := settledFileRoot(item.ID)
		_, _, err := readState[fileInfo](ctx, s.state, root+"meta")
		if err == nil {
			continue
		}
		if !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		if err := s.pinSettledFile(ctx, item, root); err != nil {
			return err
		}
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
	for _, key := range keys {
		if root := key[:strings.LastIndexByte(key, '.')+1]; !used[root] {
			if err := s.state.Delete(ctx, key); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
				return err
			}
		}
	}
	return nil
}
