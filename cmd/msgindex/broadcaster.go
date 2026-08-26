package main

import (
	"sync"
	"sync/atomic"

	"github.com/greymass/roborovski/libraries/logger"
)

type ChannelSubscription struct {
	ID             string
	Channel        uint64
	SendChan       chan<- any
	IncludeDeleted bool
}

type Broadcaster struct {
	mu            sync.RWMutex
	store         *Store
	members       *MemberCache
	subscriptions map[string]*ChannelSubscription
	connSubs      map[chan<- any][]string
	currentSeq    atomic.Uint64
	backfillLimit int
}

func NewBroadcaster(store *Store, members *MemberCache, backfillLimit int) *Broadcaster {
	return &Broadcaster{
		store:         store,
		members:       members,
		subscriptions: make(map[string]*ChannelSubscription),
		connSubs:      make(map[chan<- any][]string),
		backfillLimit: backfillLimit,
	}
}

func (b *Broadcaster) Subscribe(id string, channel uint64, sendChan chan<- any, includeDeleted bool) {
	b.mu.Lock()
	sub := &ChannelSubscription{
		ID:             id,
		Channel:        channel,
		SendChan:       sendChan,
		IncludeDeleted: includeDeleted,
	}
	b.subscriptions[id] = sub
	b.connSubs[sendChan] = append(b.connSubs[sendChan], id)
	b.mu.Unlock()

	go b.sendBackfill(sub)
}

func (b *Broadcaster) sendBackfill(sub *ChannelSubscription) {
	messages, err := b.store.GetMessagesByChannel(sub.Channel, 0, 0, b.backfillLimit, sub.IncludeDeleted)
	if err != nil {
		logger.Printf("http", "Backfill error for channel %d: %v", sub.Channel, err)
		return
	}

	if messages == nil {
		messages = []Message{}
	}

	b.store.ResolveReplyPreviews(messages)
	b.store.ResolveReactions(messages)
	b.store.ResolveThreadMeta(messages)

	msg := map[string]any{
		"type":     "backfill",
		"sub_id":   sub.ID,
		"messages": messages,
		"complete": len(messages) < b.backfillLimit,
	}

	select {
	case sub.SendChan <- msg:
	default:
	}

	memberList := b.members.GetByChannel(sub.Channel, "recent", 200, 0)
	if memberList == nil {
		memberList = []*MemberInfo{}
	}
	memberMsg := map[string]any{
		"type":    "members",
		"sub_id":  sub.ID,
		"members": memberList,
	}
	select {
	case sub.SendChan <- memberMsg:
	default:
	}
}

func (b *Broadcaster) Unsubscribe(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	sub, ok := b.subscriptions[id]
	if !ok {
		return
	}

	delete(b.subscriptions, id)

	subs := b.connSubs[sub.SendChan]
	for i, subID := range subs {
		if subID == id {
			b.connSubs[sub.SendChan] = append(subs[:i], subs[i+1:]...)
			break
		}
	}
}

func (b *Broadcaster) UnsubscribeAll(sendChan chan<- any) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, subID := range b.connSubs[sendChan] {
		delete(b.subscriptions, subID)
	}
	delete(b.connSubs, sendChan)
}

func (b *Broadcaster) BroadcastMessage(msg *Message) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	b.currentSeq.Store(msg.Seq)

	for _, sub := range b.subscriptions {
		if sub.Channel != msg.ChannelID {
			continue
		}
		if msg.Deleted && !sub.IncludeDeleted {
			continue
		}

		update := map[string]any{
			"type":    "message",
			"sub_id":  sub.ID,
			"message": msg,
		}

		select {
		case sub.SendChan <- update:
		default:
		}
	}
}

func (b *Broadcaster) BroadcastMemberJoined(channelID uint64, member *MemberInfo) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, sub := range b.subscriptions {
		if sub.Channel != channelID {
			continue
		}
		update := map[string]any{
			"type":   "member_joined",
			"sub_id": sub.ID,
			"member": member,
		}
		select {
		case sub.SendChan <- update:
		default:
		}
	}
}

func (b *Broadcaster) BroadcastMessageEdited(msg *Message) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, sub := range b.subscriptions {
		if sub.Channel != msg.ChannelID {
			continue
		}

		update := map[string]any{
			"type":    "message_edited",
			"sub_id":  sub.ID,
			"message": msg,
		}

		select {
		case sub.SendChan <- update:
		default:
		}
	}
}

func (b *Broadcaster) BroadcastMessageDeleted(channelID uint64, seq uint64) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, sub := range b.subscriptions {
		if sub.Channel != channelID {
			continue
		}

		update := map[string]any{
			"type":   "message_deleted",
			"sub_id": sub.ID,
			"seq":    seq,
		}

		select {
		case sub.SendChan <- update:
		default:
		}
	}
}

func (b *Broadcaster) BroadcastThreadMetaUpdated(channelID uint64, threadSeq uint64, meta *ThreadMeta) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, sub := range b.subscriptions {
		if sub.Channel != channelID {
			continue
		}

		update := map[string]any{
			"type":              "thread_metadata_updated",
			"sub_id":            sub.ID,
			"thread_seq":        threadSeq,
			"reply_count":       meta.ReplyCount,
			"last_reply_at":     meta.LastReplyAt,
			"participant_count": len(meta.Participants),
		}

		select {
		case sub.SendChan <- update:
		default:
		}
	}
}

func (b *Broadcaster) BroadcastReactionAdded(channelID uint64, seq uint64, emoji string, sender string) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, sub := range b.subscriptions {
		if sub.Channel != channelID {
			continue
		}

		update := map[string]any{
			"type":   "reaction_added",
			"sub_id": sub.ID,
			"seq":    seq,
			"emoji":  emoji,
			"sender": sender,
		}

		select {
		case sub.SendChan <- update:
		default:
		}
	}
}

func (b *Broadcaster) BroadcastReactionRemoved(channelID uint64, seq uint64, emoji string, sender string) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, sub := range b.subscriptions {
		if sub.Channel != channelID {
			continue
		}

		update := map[string]any{
			"type":   "reaction_removed",
			"sub_id": sub.ID,
			"seq":    seq,
			"emoji":  emoji,
			"sender": sender,
		}

		select {
		case sub.SendChan <- update:
		default:
		}
	}
}

func (b *Broadcaster) GetSubscriptionCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subscriptions)
}

func (b *Broadcaster) GetConnectionCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.connSubs)
}

func (b *Broadcaster) GetCurrentSeq() uint64 {
	return b.currentSeq.Load()
}
