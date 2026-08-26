package main

import (
	"encoding/binary"
	"encoding/json"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/logger"
)

const MaxTagSummaryTuples = 50

type TagSummary struct {
	Tags         []string        `json:"tags"`
	Count        int             `json:"count"`
	LastActivity string          `json:"last_activity,omitempty"`
	LastMessage  *MessagePreview `json:"last_message,omitempty"`
}

func (s *Store) WriteTagIndex(batch *pebble.Batch, channelID uint64, tuple TagTuple, seq uint64) error {
	return batch.Set(encodeTagIdxKey(channelID, tuple, seq), nil, nil)
}

func (s *Store) DeleteTagIndex(batch *pebble.Batch, channelID uint64, tuple TagTuple, seq uint64) error {
	return batch.Delete(encodeTagIdxKey(channelID, tuple, seq), nil)
}

func (s *Store) GetMessagesByTags(channelID uint64, tuple TagTuple, beforeSeq, afterSeq uint64, limit int, includeDeleted bool) ([]Message, error) {
	if limit <= 0 {
		limit = 50
	}
	if afterSeq > 0 && beforeSeq == 0 {
		lower := encodeTagIdxKey(channelID, tuple, afterSeq+1)
		upper := encodeTagIdxKey(channelID, tuple, ^uint64(0))
		return s.scanTagIndex(lower, upper, false, limit, includeDeleted)
	}
	if beforeSeq == 0 {
		beforeSeq = ^uint64(0)
	}
	lower := encodeTagIdxPrefix(channelID, tuple)
	upper := encodeTagIdxKey(channelID, tuple, beforeSeq)
	return s.scanTagIndex(lower, upper, true, limit, includeDeleted)
}

func (s *Store) scanTagIndex(lower, upper []byte, reverse bool, limit int, includeDeleted bool) ([]Message, error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var results []Message
	step := iter.Next
	valid := iter.First()
	if reverse {
		step = iter.Prev
		valid = iter.Last()
	}
	for ; valid && len(results) < limit; valid = step() {
		key := iter.Key()
		if len(key) != 41 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[33:41])
		msg, err := s.GetMessage(seq)
		if err != nil {
			return results, err
		}
		if msg == nil || (!includeDeleted && msg.Deleted) {
			continue
		}
		results = append(results, *msg)
	}

	if reverse {
		for i, j := 0, len(results)-1; i < j; i, j = i+1, j-1 {
			results[i], results[j] = results[j], results[i]
		}
	}
	return results, nil
}

func (s *Store) GetTagSummary(channelID uint64, tuple TagTuple) (*TagSummary, error) {
	lower := encodeTagIdxPrefix(channelID, tuple)
	upper := encodeTagIdxKey(channelID, tuple, ^uint64(0))
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	summary := &TagSummary{Tags: tuple.Strings()}
	var last *Message
	for valid := iter.Last(); valid; valid = iter.Prev() {
		key := iter.Key()
		if len(key) != 41 {
			continue
		}
		msg, err := s.GetMessage(binary.BigEndian.Uint64(key[33:41]))
		if err != nil {
			return nil, err
		}
		if msg == nil || msg.Deleted {
			continue
		}
		summary.Count++
		if last == nil {
			last = msg
		}
	}
	if last != nil {
		summary.LastActivity = last.Timestamp
		summary.LastMessage = NewMessagePreview(last)
	}
	return summary, nil
}

func (s *Store) GetTagIndexVersion() (uint64, error) {
	val, closer, err := s.db.Get(tagIndexVersionKey())
	if err != nil {
		if err == pebble.ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	defer closer.Close()
	if len(val) < 8 {
		return 0, nil
	}
	return binary.BigEndian.Uint64(val), nil
}

func tagIndexVersionKey() []byte {
	return []byte{PrefixMeta, 't', 'a', 'g', 'i', 'd', 'x'}
}

// Builds the tag index from stored messages so a running instance needs no reindex from the stream.
func (s *Store) BackfillTagIndex() error {
	version, err := s.GetTagIndexVersion()
	if err != nil {
		return err
	}
	if version >= TagIndexVersion {
		return nil
	}

	forumChannels := make(map[uint64]bool)
	channels, err := s.GetAllChannels()
	if err != nil {
		return err
	}
	for _, info := range channels {
		if isForumFormat(info.Format) {
			forumChannels[info.ID] = true
		}
	}

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: []byte{PrefixMessage},
		UpperBound: []byte{PrefixMessage + 1},
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	batch := s.db.NewIndexedBatch()
	defer batch.Close()
	scanned, indexed, decoded := 0, 0, 0
	for iter.First(); iter.Valid(); iter.Next() {
		if len(iter.Key()) != 9 {
			continue
		}
		var msg Message
		if err := json.Unmarshal(iter.Value(), &msg); err != nil {
			continue
		}
		scanned++
		if forumChannels[msg.ChannelID] && msg.Type == "" && !msg.Deleted && msg.Title == "" && msg.Body == "" && decodeForumMessage(&msg) {
			decoded++
			if err := s.WriteMessage(batch, &msg); err != nil {
				return err
			}
		}
		if len(msg.Tags) == 0 && msg.ReplyTo > 0 {
			root := msg.ThreadRoot
			if root == 0 {
				root = msg.ReplyTo
			}
			if parent, err := s.getMessageFrom(batch, root); err == nil && parent != nil && len(parent.Tags) > 0 {
				msg.Tags = parent.Tags
				if err := s.WriteMessage(batch, &msg); err != nil {
					return err
				}
			}
		}
		tuple, ok := tagTupleOf(msg.Tags)
		if !ok {
			continue
		}
		if err := s.WriteTagIndex(batch, msg.ChannelID, tuple, msg.Seq); err != nil {
			return err
		}
		indexed++
	}

	val := make([]byte, 8)
	binary.BigEndian.PutUint64(val, TagIndexVersion)
	if err := batch.Set(tagIndexVersionKey(), val, nil); err != nil {
		return err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return err
	}
	logger.Printf("startup", "Tag index built: %d of %d messages indexed, %d forum messages decoded", indexed, scanned, decoded)
	return nil
}
