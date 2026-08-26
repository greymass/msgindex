package main

import (
	"sort"
	"sync"

	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/logger"
)

type ChannelInfo struct {
	ID            uint64         `json:"id"`
	Name          string         `json:"name"`
	Owner         string         `json:"owner"`
	Format        string         `json:"format"`
	Hooks         []string       `json:"hooks"`
	MessageCount  uint64         `json:"message_count"`
	MemberCount   uint64         `json:"member_count"`
	LastMessageAt string         `json:"last_message_at"`
	ResourceStats *ResourceStats `json:"resource_stats,omitempty"`
}

type ChannelCache struct {
	mu       sync.RWMutex
	channels map[uint64]*ChannelInfo
}

func NewChannelCache() *ChannelCache {
	return &ChannelCache{
		channels: make(map[uint64]*ChannelInfo),
	}
}

func (c *ChannelCache) Track(channelID uint64, name string, timestamp string) {
	c.mu.Lock()
	if info, ok := c.channels[channelID]; ok {
		info.Name = name
		info.MessageCount++
		info.LastMessageAt = timestamp
	} else {
		c.channels[channelID] = &ChannelInfo{
			ID:            channelID,
			Name:          name,
			MessageCount:  1,
			LastMessageAt: timestamp,
		}
	}
	c.mu.Unlock()
}

func (c *ChannelCache) SetOwner(channelID uint64, name string, owner string) {
	c.mu.Lock()
	if info, ok := c.channels[channelID]; ok {
		info.Owner = owner
		info.Name = name
	} else {
		c.channels[channelID] = &ChannelInfo{
			ID:    channelID,
			Name:  name,
			Owner: owner,
		}
	}
	c.mu.Unlock()
}

func (c *ChannelCache) SetFormat(channelID uint64, format string) {
	c.mu.Lock()
	if info, ok := c.channels[channelID]; ok {
		info.Format = format
	} else {
		c.channels[channelID] = &ChannelInfo{
			ID:     channelID,
			Format: format,
		}
	}
	c.mu.Unlock()
}

func (c *ChannelCache) SetHooks(channelID uint64, hooks []string) {
	c.mu.Lock()
	if info, ok := c.channels[channelID]; ok {
		info.Hooks = hooks
	} else {
		c.channels[channelID] = &ChannelInfo{
			ID:    channelID,
			Hooks: hooks,
		}
	}
	c.mu.Unlock()
}

func (c *ChannelCache) Remove(channelID uint64) {
	c.mu.Lock()
	delete(c.channels, channelID)
	c.mu.Unlock()
}

func (c *ChannelCache) Get(channelID uint64) *ChannelInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if info, ok := c.channels[channelID]; ok {
		cp := *info
		if cp.Hooks == nil {
			cp.Hooks = []string{}
		}
		return &cp
	}
	return nil
}

func (c *ChannelCache) GetAll() []*ChannelInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()

	result := make([]*ChannelInfo, 0, len(c.channels))
	for _, info := range c.channels {
		cp := *info
		if cp.Hooks == nil {
			cp.Hooks = []string{}
		}
		result = append(result, &cp)
	}

	sort.Slice(result, func(i, j int) bool {
		a, b := result[i].LastMessageAt, result[j].LastMessageAt
		if a == "" && b == "" {
			return false
		}
		if a == "" {
			return false
		}
		if b == "" {
			return true
		}
		return a > b
	})

	return result
}

func (c *ChannelCache) Count() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.channels)
}

func (c *ChannelCache) LoadFromStore(store *Store) {
	channels, err := store.GetAllChannels()
	if err != nil {
		logger.Printf("startup", "Failed to load channels: %v", err)
		return
	}
	c.mu.Lock()
	for _, info := range channels {
		c.channels[info.ID] = info
	}
	c.mu.Unlock()
	logger.Printf("startup", "Loaded %d channels from database", len(channels))

	msgs, err := store.GetRecentChannels()
	if err != nil {
		logger.Printf("startup", "Failed to scan channel index: %v", err)
		return
	}
	c.mu.Lock()
	for id, name := range msgs {
		if _, ok := c.channels[id]; !ok {
			c.channels[id] = &ChannelInfo{ID: id, Name: name}
		} else if c.channels[id].Name == "" {
			c.channels[id].Name = name
		}
	}
	c.mu.Unlock()

	c.mu.RLock()
	var needsCount []uint64
	for id, info := range c.channels {
		if info.MessageCount == 0 {
			needsCount = append(needsCount, id)
		}
	}
	c.mu.RUnlock()

	if len(needsCount) > 0 {
		var recovered int
		c.mu.Lock()
		for _, id := range needsCount {
			count := store.CountChannelMessages(id)
			if count > 0 {
				c.channels[id].MessageCount = count
				recovered++
			}
		}
		c.mu.Unlock()
		if recovered > 0 {
			logger.Printf("startup", "Recovered message counts for %d channels from index", recovered)
		}
	}

	c.mu.RLock()
	var needsTimestamp []uint64
	for id, info := range c.channels {
		if info.LastMessageAt == "" {
			needsTimestamp = append(needsTimestamp, id)
		}
	}
	c.mu.RUnlock()

	if len(needsTimestamp) > 0 {
		var recovered int
		c.mu.Lock()
		for _, id := range needsTimestamp {
			ts := store.GetLastMessageTimestamp(id)
			if ts != "" {
				c.channels[id].LastMessageAt = ts
				recovered++
			}
		}
		c.mu.Unlock()
		if recovered > 0 {
			logger.Printf("startup", "Recovered last message timestamps for %d channels from index", recovered)
		}
	}
}

func (c *ChannelCache) SetMemberCount(channelID uint64, count uint64) {
	c.mu.Lock()
	if info, ok := c.channels[channelID]; ok {
		info.MemberCount = count
	}
	c.mu.Unlock()
}

func (c *ChannelCache) TrackResources(channelID uint64, cpuUs, netWords uint32) {
	c.mu.Lock()
	info, ok := c.channels[channelID]
	if !ok {
		c.mu.Unlock()
		return
	}
	if info.ResourceStats == nil {
		info.ResourceStats = &ResourceStats{}
	}
	rs := info.ResourceStats
	rs.SampleCount++
	if rs.SampleCount <= 20 {
		rs.AvgCpuUs += (float64(cpuUs) - rs.AvgCpuUs) / float64(rs.SampleCount)
		rs.AvgNetWords += (float64(netWords) - rs.AvgNetWords) / float64(rs.SampleCount)
	} else {
		const alpha = 0.05
		rs.AvgCpuUs = rs.AvgCpuUs*(1-alpha) + float64(cpuUs)*alpha
		rs.AvgNetWords = rs.AvgNetWords*(1-alpha) + float64(netWords)*alpha
	}
	c.mu.Unlock()
}

func (c *ChannelCache) NameToID(name string) uint64 {
	return chain.StringToName(name)
}
