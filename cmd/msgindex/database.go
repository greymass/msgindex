package main

import (
	"encoding/binary"
	"encoding/json"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/logger"
)

type Store struct {
	db       *pebble.DB
	readOnly bool
}

func NewStore(path string, readOnly bool) (*Store, error) {
	opts := &pebble.Options{
		ReadOnly: readOnly,
	}

	db, err := pebble.Open(path, opts)
	if err != nil {
		return nil, err
	}

	logger.Printf("pebble", "Database opened: %s (read-only: %v)", path, readOnly)

	return &Store{
		db:       db,
		readOnly: readOnly,
	}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) NewBatch() *pebble.Batch {
	return s.db.NewIndexedBatch()
}

func (s *Store) GetLastGlobalSeq() (uint64, error) {
	key := []byte{PrefixMeta, 's', 'e', 'q'}
	val, closer, err := s.db.Get(key)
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

func (s *Store) SetLastGlobalSeq(batch *pebble.Batch, seq uint64) error {
	key := []byte{PrefixMeta, 's', 'e', 'q'}
	val := make([]byte, 8)
	binary.BigEndian.PutUint64(val, seq)
	return batch.Set(key, val, nil)
}

func (s *Store) WriteMessage(batch *pebble.Batch, msg *Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	if err := batch.Set(encodeMessageKey(msg.Seq), data, nil); err != nil {
		return err
	}

	return batch.Set(encodeChannelIdxKey(msg.ChannelID, msg.Seq), nil, nil)
}

func (s *Store) GetMessage(seq uint64) (*Message, error) {
	return s.getMessageFrom(s.db, seq)
}

func (s *Store) GetMessageFromBatch(batch *pebble.Batch, seq uint64) (*Message, error) {
	return s.getMessageFrom(batch, seq)
}

func (s *Store) getMessageFrom(reader pebble.Reader, seq uint64) (*Message, error) {
	val, closer, err := reader.Get(encodeMessageKey(seq))
	if err != nil {
		if err == pebble.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	defer closer.Close()

	var msg Message
	if err := json.Unmarshal(val, &msg); err != nil {
		return nil, err
	}
	return &msg, nil
}

func (s *Store) GetMessagesByChannel(channel uint64, beforeSeq uint64, afterSeq uint64, limit int, includeDeleted bool) ([]Message, error) {
	if limit <= 0 {
		limit = 50
	}

	if beforeSeq > 0 {
		return s.getMessagesBefore(channel, beforeSeq, limit, includeDeleted)
	}
	if afterSeq > 0 {
		return s.getMessagesAfter(channel, afterSeq, limit, includeDeleted)
	}
	return s.getMessagesBefore(channel, ^uint64(0), limit, includeDeleted)
}

func (s *Store) getMessagesBefore(channel uint64, beforeSeq uint64, limit int, includeDeleted bool) ([]Message, error) {
	lowerBound := make([]byte, 17)
	lowerBound[0] = PrefixChannelIdx
	binary.BigEndian.PutUint64(lowerBound[1:9], channel)

	upperBound := encodeChannelIdxKey(channel, beforeSeq)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: lowerBound,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var results []Message
	for iter.Last(); iter.Valid() && len(results) < limit; iter.Prev() {
		key := iter.Key()
		if len(key) != 17 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[9:17])
		val, closer, err := s.db.Get(encodeMessageKey(seq))
		if err != nil {
			if err == pebble.ErrNotFound {
				continue
			}
			return results, err
		}
		var msg Message
		if err := json.Unmarshal(val, &msg); err != nil {
			closer.Close()
			continue
		}
		closer.Close()
		if !includeDeleted && msg.Deleted {
			continue
		}
		results = append(results, msg)
	}

	for i, j := 0, len(results)-1; i < j; i, j = i+1, j-1 {
		results[i], results[j] = results[j], results[i]
	}

	return results, nil
}

func (s *Store) getMessagesAfter(channel uint64, afterSeq uint64, limit int, includeDeleted bool) ([]Message, error) {
	startKey := encodeChannelIdxKey(channel, afterSeq+1)

	endKey := make([]byte, 9)
	endKey[0] = PrefixChannelIdx
	binary.BigEndian.PutUint64(endKey[1:9], channel+1)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var results []Message
	for iter.First(); iter.Valid() && len(results) < limit; iter.Next() {
		key := iter.Key()
		if len(key) != 17 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[9:17])
		val, closer, err := s.db.Get(encodeMessageKey(seq))
		if err != nil {
			if err == pebble.ErrNotFound {
				continue
			}
			return results, err
		}
		var msg Message
		if err := json.Unmarshal(val, &msg); err != nil {
			closer.Close()
			continue
		}
		closer.Close()
		if !includeDeleted && msg.Deleted {
			continue
		}
		results = append(results, msg)
	}

	return results, nil
}

func (s *Store) WriteThreadIndex(batch *pebble.Batch, channelID, replyToSeq, replySeq uint64) error {
	return batch.Set(encodeThreadIdxKey(channelID, replyToSeq, replySeq), nil, nil)
}

func (s *Store) GetThreadMeta(seq uint64) (*ThreadMeta, error) {
	return s.getThreadMetaFrom(s.db, seq)
}

func (s *Store) GetThreadMetaFromBatch(batch *pebble.Batch, seq uint64) (*ThreadMeta, error) {
	return s.getThreadMetaFrom(batch, seq)
}

func (s *Store) getThreadMetaFrom(reader pebble.Reader, seq uint64) (*ThreadMeta, error) {
	val, closer, err := reader.Get(encodeThreadMetaKey(seq))
	if err != nil {
		if err == pebble.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	defer closer.Close()

	var meta ThreadMeta
	if err := json.Unmarshal(val, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func (s *Store) WriteThreadMeta(batch *pebble.Batch, seq uint64, meta *ThreadMeta) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return batch.Set(encodeThreadMetaKey(seq), data, nil)
}

func (s *Store) GetThreadReplies(channelID, threadRootSeq uint64, beforeSeq, afterSeq uint64, limit int, includeDeleted bool) ([]Message, error) {
	if limit <= 0 {
		limit = 50
	}

	if beforeSeq > 0 {
		return s.getThreadRepliesBefore(channelID, threadRootSeq, beforeSeq, limit, includeDeleted)
	}
	if afterSeq > 0 {
		return s.getThreadRepliesAfter(channelID, threadRootSeq, afterSeq, limit, includeDeleted)
	}
	return s.getThreadRepliesBefore(channelID, threadRootSeq, ^uint64(0), limit, includeDeleted)
}

func (s *Store) getThreadRepliesBefore(channelID, threadRootSeq, beforeSeq uint64, limit int, includeDeleted bool) ([]Message, error) {
	lowerBound := make([]byte, 17)
	lowerBound[0] = PrefixThreadIdx
	binary.BigEndian.PutUint64(lowerBound[1:9], channelID)
	binary.BigEndian.PutUint64(lowerBound[9:17], threadRootSeq)

	upperBound := encodeThreadIdxKey(channelID, threadRootSeq, beforeSeq)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: lowerBound,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var results []Message
	for iter.Last(); iter.Valid() && len(results) < limit; iter.Prev() {
		key := iter.Key()
		if len(key) != 25 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[17:25])
		val, closer, err := s.db.Get(encodeMessageKey(seq))
		if err != nil {
			if err == pebble.ErrNotFound {
				continue
			}
			return results, err
		}
		var msg Message
		if err := json.Unmarshal(val, &msg); err != nil {
			closer.Close()
			continue
		}
		closer.Close()
		if !includeDeleted && msg.Deleted {
			continue
		}
		results = append(results, msg)
	}

	for i, j := 0, len(results)-1; i < j; i, j = i+1, j-1 {
		results[i], results[j] = results[j], results[i]
	}

	return results, nil
}

func (s *Store) getThreadRepliesAfter(channelID, threadRootSeq, afterSeq uint64, limit int, includeDeleted bool) ([]Message, error) {
	startKey := encodeThreadIdxKey(channelID, threadRootSeq, afterSeq+1)

	endKey := make([]byte, 17)
	endKey[0] = PrefixThreadIdx
	binary.BigEndian.PutUint64(endKey[1:9], channelID)
	binary.BigEndian.PutUint64(endKey[9:17], threadRootSeq+1)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var results []Message
	for iter.First(); iter.Valid() && len(results) < limit; iter.Next() {
		key := iter.Key()
		if len(key) != 25 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[17:25])
		val, closer, err := s.db.Get(encodeMessageKey(seq))
		if err != nil {
			if err == pebble.ErrNotFound {
				continue
			}
			return results, err
		}
		var msg Message
		if err := json.Unmarshal(val, &msg); err != nil {
			closer.Close()
			continue
		}
		closer.Close()
		if !includeDeleted && msg.Deleted {
			continue
		}
		results = append(results, msg)
	}

	return results, nil
}

func (s *Store) GetThreadsByChannel(channelID uint64, beforeSeq uint64, limit int, includeDeleted bool) ([]Message, error) {
	if limit <= 0 {
		limit = 50
	}
	if beforeSeq == 0 {
		beforeSeq = ^uint64(0)
	}

	lowerBound := make([]byte, 17)
	lowerBound[0] = PrefixChannelIdx
	binary.BigEndian.PutUint64(lowerBound[1:9], channelID)

	upperBound := encodeChannelIdxKey(channelID, beforeSeq)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: lowerBound,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var results []Message
	for iter.Last(); iter.Valid() && len(results) < limit; iter.Prev() {
		key := iter.Key()
		if len(key) != 17 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[9:17])
		val, closer, err := s.db.Get(encodeMessageKey(seq))
		if err != nil {
			if err == pebble.ErrNotFound {
				continue
			}
			return results, err
		}
		var msg Message
		if err := json.Unmarshal(val, &msg); err != nil {
			closer.Close()
			continue
		}
		closer.Close()
		if msg.ReplyTo != 0 || msg.Type == "system" {
			continue
		}
		if !includeDeleted && msg.Deleted {
			continue
		}
		results = append(results, msg)
	}

	for i, j := 0, len(results)-1; i < j; i, j = i+1, j-1 {
		results[i], results[j] = results[j], results[i]
	}

	return results, nil
}

func (s *Store) ResolveThreadMeta(messages []Message) {
	for i := range messages {
		meta, err := s.GetThreadMeta(messages[i].Seq)
		if err != nil || meta == nil {
			continue
		}
		messages[i].ThreadReplyCount = meta.ReplyCount
		messages[i].ThreadLastReplyAt = meta.LastReplyAt
		messages[i].ThreadParticipantCount = len(meta.Participants)
	}
}

func (s *Store) GetReactions(seq uint64) ([]Reaction, error) {
	return s.getReactionsFrom(s.db, seq)
}

func (s *Store) GetReactionsFromBatch(batch *pebble.Batch, seq uint64) ([]Reaction, error) {
	return s.getReactionsFrom(batch, seq)
}

func (s *Store) getReactionsFrom(reader pebble.Reader, seq uint64) ([]Reaction, error) {
	val, closer, err := reader.Get(encodeReactionKey(seq))
	if err != nil {
		if err == pebble.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	defer closer.Close()

	var reactions []Reaction
	if err := json.Unmarshal(val, &reactions); err != nil {
		return nil, err
	}
	return reactions, nil
}

func (s *Store) WriteReactions(batch *pebble.Batch, seq uint64, reactions []Reaction) error {
	key := encodeReactionKey(seq)
	if len(reactions) == 0 {
		return batch.Delete(key, nil)
	}
	data, err := json.Marshal(reactions)
	if err != nil {
		return err
	}
	return batch.Set(key, data, nil)
}

func (s *Store) ResolveReactions(messages []Message) {
	for i := range messages {
		reactions, err := s.GetReactions(messages[i].Seq)
		if err != nil || len(reactions) == 0 {
			continue
		}
		messages[i].Reactions = reactions
	}
}

func (s *Store) ResolveReplyPreviews(messages []Message) {
	for i := range messages {
		if messages[i].ReplyTo == 0 {
			continue
		}
		parent, err := s.GetMessage(messages[i].ReplyTo)
		if err != nil || parent == nil {
			continue
		}
		messages[i].ReplyToPreview = NewMessagePreview(parent)
	}
}

func (s *Store) GetRecentChannels() (map[uint64]string, error) {
	startKey := []byte{PrefixChannelIdx}
	endKey := []byte{PrefixChannelIdx + 1}

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	seen := make(map[uint64]bool)
	result := make(map[uint64]string)

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != 17 {
			continue
		}
		channelID := binary.BigEndian.Uint64(key[1:9])
		if seen[channelID] {
			continue
		}
		seen[channelID] = true

		seq := binary.BigEndian.Uint64(key[9:17])
		msgVal, closer, err := s.db.Get(encodeMessageKey(seq))
		if err != nil {
			continue
		}
		var msg Message
		if err := json.Unmarshal(msgVal, &msg); err != nil {
			closer.Close()
			continue
		}
		closer.Close()
		result[channelID] = msg.Channel
	}

	return result, nil
}

func (s *Store) WriteChannel(batch *pebble.Batch, info *ChannelInfo) error {
	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	return batch.Set(encodeChannelKey(info.ID), data, nil)
}

func (s *Store) DeleteChannel(batch *pebble.Batch, channelID uint64) error {
	return batch.Delete(encodeChannelKey(channelID), nil)
}

func (s *Store) GetAllChannels() ([]*ChannelInfo, error) {
	startKey := []byte{PrefixChannel}
	endKey := []byte{PrefixChannel + 1}

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var result []*ChannelInfo
	for iter.First(); iter.Valid(); iter.Next() {
		var info ChannelInfo
		if err := json.Unmarshal(iter.Value(), &info); err != nil {
			continue
		}
		result = append(result, &info)
	}
	return result, nil
}

func (s *Store) CountChannelMessages(channelID uint64) uint64 {
	var count uint64
	s.forEachChannelMessage(channelID, func(msg *Message) {
		if msg.Type != "system" {
			count++
		}
	})
	return count
}

func (s *Store) GetLastMessageTimestamp(channelID uint64) string {
	var last string
	s.forEachChannelMessage(channelID, func(msg *Message) {
		if msg.Type != "system" {
			last = msg.Timestamp
		}
	})
	return last
}

func (s *Store) forEachChannelMessage(channelID uint64, fn func(*Message)) {
	endKey := make([]byte, 9)
	endKey[0] = PrefixChannelIdx
	binary.BigEndian.PutUint64(endKey[1:9], channelID+1)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: encodeChannelIdxKey(channelID, 0),
		UpperBound: endKey,
	})
	if err != nil {
		return
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != 17 {
			continue
		}
		msg, err := s.GetMessage(binary.BigEndian.Uint64(key[9:17]))
		if err != nil || msg == nil {
			continue
		}
		fn(msg)
	}
}

func (s *Store) WriteMember(batch *pebble.Batch, info *MemberInfo) error {
	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	return batch.Set(encodeMemberKey(info.ChannelID, info.AccountID), data, nil)
}

func (s *Store) GetAllMembers() ([]*MemberInfo, error) {
	startKey := []byte{PrefixMember}
	endKey := []byte{PrefixMember + 1}

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var result []*MemberInfo
	for iter.First(); iter.Valid(); iter.Next() {
		var info MemberInfo
		if err := json.Unmarshal(iter.Value(), &info); err != nil {
			continue
		}
		result = append(result, &info)
	}
	return result, nil
}

func (s *Store) DeleteChannelMembers(batch *pebble.Batch, channelID uint64) error {
	startKey := encodeMemberKey(channelID, 0)
	endKey := encodeMemberKey(channelID+1, 0)
	return batch.DeleteRange(startKey, endKey, nil)
}

func (s *Store) DeleteChannelIndexes(batch *pebble.Batch, channelID uint64) error {
	for _, prefix := range []byte{PrefixChannelIdx, PrefixThreadIdx, PrefixTagIdx} {
		start := make([]byte, 9)
		start[0] = prefix
		binary.BigEndian.PutUint64(start[1:], channelID)
		end := make([]byte, 9)
		end[0] = prefix
		binary.BigEndian.PutUint64(end[1:], channelID+1)
		if err := batch.DeleteRange(start, end, nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) DeleteMessagesBeforeSeq(cutoffSeq uint64) (int, error) {
	batch := s.db.NewBatch()
	defer batch.Close()

	msgStart := []byte{PrefixMessage}
	msgEnd := encodeMessageKey(cutoffSeq)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: msgStart,
		UpperBound: msgEnd,
	})
	if err != nil {
		return 0, err
	}

	count := 0
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != 9 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[1:9])

		var msg Message
		if err := json.Unmarshal(iter.Value(), &msg); err == nil {
			batch.Delete(encodeChannelIdxKey(msg.ChannelID, seq), nil)
			if msg.ReplyTo > 0 {
				threadRoot := msg.ThreadRoot
				if threadRoot == 0 {
					threadRoot = msg.ReplyTo
				}
				batch.Delete(encodeThreadIdxKey(msg.ChannelID, threadRoot, seq), nil)
			}
			if tuple, ok := tagTupleOf(msg.Tags); ok {
				batch.Delete(encodeTagIdxKey(msg.ChannelID, tuple, seq), nil)
			}
		}

		batch.Delete(encodeThreadMetaKey(seq), nil)

		keyCopy := make([]byte, len(key))
		copy(keyCopy, key)
		batch.Delete(keyCopy, nil)
		count++
	}
	iter.Close()

	if count > 0 {
		if err := batch.Commit(pebble.Sync); err != nil {
			return 0, err
		}
		logger.Printf("retention", "Pruned %d messages below seq %d", count, cutoffSeq)
	}

	return count, nil
}
