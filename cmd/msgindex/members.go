package main

import (
	"encoding/binary"
	"encoding/json"
	"sort"
	"sync"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/logger"
)

type MemberCache struct {
	mu      sync.RWMutex
	members map[uint64]map[uint64]*MemberInfo
}

func NewMemberCache() *MemberCache {
	return &MemberCache{
		members: make(map[uint64]map[uint64]*MemberInfo),
	}
}

func (m *MemberCache) Track(channelID, accountID uint64, account, timestamp string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	channel, ok := m.members[channelID]
	if !ok {
		channel = make(map[uint64]*MemberInfo)
		m.members[channelID] = channel
	}

	if info, ok := channel[accountID]; ok {
		info.MessageCount++
		info.LastActiveAt = timestamp
		return false
	}

	channel[accountID] = &MemberInfo{
		Account:      account,
		AccountID:    accountID,
		ChannelID:    channelID,
		MessageCount: 1,
		LastActiveAt: timestamp,
	}
	return true
}

func (m *MemberCache) Get(channelID, accountID uint64) *MemberInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	channel, ok := m.members[channelID]
	if !ok {
		return nil
	}
	info, ok := channel[accountID]
	if !ok {
		return nil
	}
	cp := *info
	return &cp
}

func (m *MemberCache) GetByChannel(channelID uint64, sortBy string, limit, offset int) []*MemberInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	channel, ok := m.members[channelID]
	if !ok {
		return nil
	}

	result := make([]*MemberInfo, 0, len(channel))
	for _, info := range channel {
		cp := *info
		result = append(result, &cp)
	}

	switch sortBy {
	case "messages":
		sort.Slice(result, func(i, j int) bool {
			return result[i].MessageCount > result[j].MessageCount
		})
	default:
		sort.Slice(result, func(i, j int) bool {
			return result[i].LastActiveAt > result[j].LastActiveAt
		})
	}

	if offset >= len(result) {
		return nil
	}
	result = result[offset:]
	if limit > 0 && limit < len(result) {
		result = result[:limit]
	}
	return result
}

func (m *MemberCache) CountByChannel(channelID uint64) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.members[channelID])
}

func (m *MemberCache) Remove(channelID uint64) {
	m.mu.Lock()
	delete(m.members, channelID)
	m.mu.Unlock()
}

func (m *MemberCache) GetChannelIDs() []uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ids := make([]uint64, 0, len(m.members))
	for id := range m.members {
		ids = append(ids, id)
	}
	return ids
}

func (m *MemberCache) LoadFromStore(store *Store) {
	startKey := []byte{PrefixMember}
	endKey := []byte{PrefixMember + 1}

	iter, err := store.db.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		logger.Printf("startup", "Failed to load members: %v", err)
		return
	}
	defer iter.Close()

	var count int
	m.mu.Lock()
	for iter.First(); iter.Valid(); iter.Next() {
		var info MemberInfo
		if err := json.Unmarshal(iter.Value(), &info); err != nil {
			continue
		}
		key := iter.Key()
		if len(key) == 17 {
			info.ChannelID = binary.BigEndian.Uint64(key[1:9])
			info.AccountID = binary.BigEndian.Uint64(key[9:17])
		}

		channel, ok := m.members[info.ChannelID]
		if !ok {
			channel = make(map[uint64]*MemberInfo)
			m.members[info.ChannelID] = channel
		}
		channel[info.AccountID] = &info
		count++
	}
	m.mu.Unlock()
	logger.Printf("startup", "Loaded %d members from database", count)
}
