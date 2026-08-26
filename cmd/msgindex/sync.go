package main

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/actionstream"
	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/logger"
)

type Syncer struct {
	store       *Store
	cfg         *Config
	channels    *ChannelCache
	members     *MemberCache
	broadcaster *Broadcaster
	client      *actionstream.Client
	stopCh      chan struct{}
	wg          sync.WaitGroup
}

func NewSyncer(store *Store, cfg *Config, channels *ChannelCache, members *MemberCache, broadcaster *Broadcaster) *Syncer {
	return &Syncer{
		store:       store,
		cfg:         cfg,
		channels:    channels,
		members:     members,
		broadcaster: broadcaster,
		stopCh:      make(chan struct{}),
	}
}

func (s *Syncer) Start() error {
	source := s.cfg.ActionStreamSource
	if source == "" {
		return fmt.Errorf("actionstream-source is required")
	}

	if !strings.HasPrefix(source, "stream://") {
		return fmt.Errorf("invalid actionstream-source: must be stream://host:port or stream:///path/to.sock")
	}

	addr := strings.TrimPrefix(source, "stream://")

	lastSeq, err := s.store.GetLastGlobalSeq()
	if err != nil {
		return err
	}

	contractName := chain.StringToName(s.cfg.MsgContract)
	contracts := []uint64{contractName}
	for _, h := range s.cfg.HookContracts {
		contracts = append(contracts, chain.StringToName(h))
	}
	filter := actionstream.Filter{
		Contracts: contracts,
	}

	startSeq := lastSeq + 1
	logger.Printf("sync", "Starting sync: lastSeq=%d startSeq=%d contract=%s (0x%x)", lastSeq, startSeq, s.cfg.MsgContract, contractName)
	if len(s.cfg.HookContracts) > 0 {
		logger.Printf("sync", "Hook contracts: %s", strings.Join(s.cfg.HookContracts, ", "))
	}

	clientCfg := actionstream.DefaultClientConfig()
	clientCfg.Debug = s.cfg.Debug
	clientCfg.Decode = true

	s.client = actionstream.NewClient(addr, filter, startSeq, clientCfg)

	if err := s.client.Connect(); err != nil {
		return err
	}

	logger.Printf("sync", "Connected to actionstream at %s, resuming from seq %d", addr, startSeq)

	s.wg.Add(1)
	go s.syncLoop()
	return nil
}

func (s *Syncer) Stop() {
	close(s.stopCh)
	if s.client != nil {
		s.client.Close()
	}
	s.wg.Wait()
}

func (s *Syncer) syncLoop() {
	defer s.wg.Done()

	logger.Printf("sync", "Sync loop started for %s", s.cfg.MsgContract)

	var batch *pebble.Batch
	var batchCount int
	var lastSeq uint64
	batchStart := time.Now()

	flushBatch := func() {
		if batch == nil || batchCount == 0 {
			return
		}
		if err := s.store.SetLastGlobalSeq(batch, lastSeq); err != nil {
			logger.Printf("sync", "Error setting last seq: %v", err)
			batch.Close()
			batch = nil
			batchCount = 0
			return
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			logger.Printf("sync", "Error committing batch: %v", err)
		} else {
			elapsed := time.Since(batchStart)
			logger.Printf("commit", "Committed %d actions in %v, lastSeq=%d channels=%d",
				batchCount, elapsed, lastSeq, s.channels.Count())
		}
		batch.Close()
		batch = nil
		batchCount = 0
		batchStart = time.Now()
	}

	flushTicker := time.NewTicker(1 * time.Second)
	defer flushTicker.Stop()

	statusTicker := time.NewTicker(10 * time.Second)
	defer statusTicker.Stop()

	var totalActions uint64

	for {
		select {
		case <-s.stopCh:
			flushBatch()
			logger.Printf("sync", "Sync loop stopped")
			return

		case <-statusTicker.C:
			headSeq := s.client.GetHeadSeq()
			libSeq := s.client.GetLIBSeq()
			catchupDone := s.client.IsCatchupComplete()
			logger.Printf("status", "Status: actions_received=%d head=%d lib=%d catchup=%v channels=%d",
				totalActions, headSeq, libSeq, catchupDone, s.channels.Count())

		case <-flushTicker.C:
			if batchCount > 0 {
				flushBatch()
			}

		default:
			action, hasAction, err := s.client.NextWithTimeout(100 * time.Millisecond)
			if err != nil {
				logger.Printf("sync", "Error from actionstream: %v", err)
				continue
			}
			if !hasAction {
				continue
			}

			totalActions++

			logger.Printf("debug-action", "%s::%s seq=%d block=%d receiver=%s",
				action.Contract, action.Action, action.GlobalSeq, action.BlockNum, action.Receiver)

			if action.Receiver != action.Contract {
				continue
			}

			switch action.Action {
			case "send", "reply", "edit", "del", "react", "unreact", "create", "setformat", "sethooks", "destroy", "setowner",
				"allow", "disallow", "block", "unblock", "setgate", "removegate":
			default:
				continue
			}

			if batch == nil {
				batch = s.store.NewBatch()
				batchStart = time.Now()
			}

			if err := s.processAction(batch, &action); err != nil {
				logger.Printf("sync", "Error processing action %s::%s seq=%d: %v",
					action.Contract, action.Action, action.GlobalSeq, err)
				continue
			}

			lastSeq = action.GlobalSeq
			batchCount++

			if batchCount >= s.cfg.BatchSize {
				flushBatch()
			}
		}
	}
}

type sendActionData struct {
	Sender  string `json:"sender"`
	Channel string `json:"channel"`
	Content string `json:"content"`
}

type createActionData struct {
	Owner   string `json:"owner"`
	Channel string `json:"channel"`
}

type setformatActionData struct {
	Owner   string `json:"owner"`
	Channel string `json:"channel"`
	Format  string `json:"format"`
}

type sethooksActionData struct {
	Owner   string   `json:"owner"`
	Channel string   `json:"channel"`
	Hooks   []string `json:"hooks"`
}

type editActionData struct {
	Sender  string `json:"sender"`
	Channel string `json:"channel"`
	Seq     uint64 `json:"seq"`
	Content string `json:"content"`
}

type replyActionData = editActionData

type reactActionData = editActionData

type delActionData struct {
	Sender  string `json:"sender"`
	Channel string `json:"channel"`
	Seq     uint64 `json:"seq"`
}

type destroyActionData struct {
	Owner   string `json:"owner"`
	Channel string `json:"channel"`
}

type setownerActionData struct {
	Owner    string `json:"owner"`
	Channel  string `json:"channel"`
	NewOwner string `json:"newowner"`
}

// Readable JSON here means the server predates the 92-byte header.
func trxIDAsASCII(trxID string) string {
	raw, err := hex.DecodeString(trxID)
	if err != nil {
		return ""
	}
	return string(raw)
}

func truncate(b []byte, n int) string {
	if len(b) > n {
		return string(b[:n]) + "..."
	}
	return string(b)
}

func (s *Syncer) processAction(batch *pebble.Batch, action *actionstream.Action) error {
	logger.Printf("debug-parse", "Action: %s::%s globalSeq=%d blockNum=%d dataLen=%d trxid=%s trxid_ascii=%q data=%q",
		action.Contract, action.Action, action.GlobalSeq, action.BlockNum, len(action.ActionData),
		action.TrxID, trxIDAsASCII(action.TrxID), truncate(action.ActionData, 64))

	if action.Contract == s.cfg.MsgContract {
		switch action.Action {
		case "send":
			return s.processSend(batch, action)
		case "reply":
			return s.processReply(batch, action)
		case "edit":
			return s.processEdit(batch, action)
		case "del":
			return s.processDel(batch, action)
		case "react":
			return s.processReact(batch, action)
		case "unreact":
			return s.processUnreact(batch, action)
		case "create":
			return s.processCreate(batch, action)
		case "setformat":
			return s.processSetFormat(batch, action)
		case "sethooks":
			return s.processSetHooks(batch, action)
		case "destroy":
			return s.processDestroy(batch, action)
		case "setowner":
			return s.processSetOwner(batch, action)
		}
		return nil
	}

	switch action.Action {
	case "allow":
		return s.processAllow(batch, action)
	case "disallow":
		return s.processDisallow(batch, action)
	case "block":
		return s.processBlock(batch, action)
	case "unblock":
		return s.processUnblock(batch, action)
	case "setgate":
		return s.processSetGate(batch, action)
	case "removegate":
		return s.processRemoveGate(batch, action)
	}
	return nil
}

func (s *Syncer) processSend(batch *pebble.Batch, action *actionstream.Action) error {
	var data sendActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse send action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	timestamp := chain.Uint32ToTime(action.BlockTime)
	s.channels.Track(channelID, data.Channel, timestamp)

	if action.CpuUsageUs > 0 || action.NetUsageWords > 0 {
		s.channels.TrackResources(channelID, action.CpuUsageUs, action.NetUsageWords)
	}

	accountID := chain.StringToName(data.Sender)
	isNewMember := s.members.Track(channelID, accountID, data.Sender, timestamp)

	s.channels.SetMemberCount(channelID, uint64(s.members.CountByChannel(channelID)))

	if info := s.channels.Get(channelID); info != nil {
		if err := s.store.WriteChannel(batch, info); err != nil {
			return err
		}
	}

	if memberInfo := s.members.Get(channelID, accountID); memberInfo != nil {
		if err := s.store.WriteMember(batch, memberInfo); err != nil {
			return err
		}
	}

	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: timestamp,
		Sender:    data.Sender,
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   data.Content,
	}

	s.decodeForumContent(channelID, msg)

	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	if err := s.writeTagIndex(batch, msg); err != nil {
		return err
	}

	logger.Printf("debug-parse", "  -> message seq=%d channel=%s sender=%s", msg.Seq, msg.Channel, msg.Sender)

	s.broadcaster.BroadcastMessage(msg)

	if isNewMember {
		if memberInfo := s.members.Get(channelID, accountID); memberInfo != nil {
			s.broadcaster.BroadcastMemberJoined(channelID, memberInfo)
		}
	}

	return nil
}

func (s *Syncer) processReply(batch *pebble.Batch, action *actionstream.Action) error {
	var data replyActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse reply action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	timestamp := chain.Uint32ToTime(action.BlockTime)
	s.channels.Track(channelID, data.Channel, timestamp)

	if action.CpuUsageUs > 0 || action.NetUsageWords > 0 {
		s.channels.TrackResources(channelID, action.CpuUsageUs, action.NetUsageWords)
	}

	accountID := chain.StringToName(data.Sender)
	isNewMember := s.members.Track(channelID, accountID, data.Sender, timestamp)

	s.channels.SetMemberCount(channelID, uint64(s.members.CountByChannel(channelID)))

	if info := s.channels.Get(channelID); info != nil {
		if err := s.store.WriteChannel(batch, info); err != nil {
			return err
		}
	}

	if memberInfo := s.members.Get(channelID, accountID); memberInfo != nil {
		if err := s.store.WriteMember(batch, memberInfo); err != nil {
			return err
		}
	}

	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: timestamp,
		Sender:    data.Sender,
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   data.Content,
		ReplyTo:   data.Seq,
	}

	s.decodeForumContent(channelID, msg)

	threadRoot := data.Seq
	parent, err := s.store.GetMessageFromBatch(batch, data.Seq)
	if err == nil && parent != nil {
		if parent.ThreadRoot > 0 {
			threadRoot = parent.ThreadRoot
		} else if parent.ReplyTo > 0 {
			threadRoot = parent.ReplyTo
		}
		msg.ReplyToPreview = NewMessagePreview(parent)
		if len(msg.Tags) == 0 {
			msg.Tags = parent.Tags
		}
	}
	msg.ThreadRoot = threadRoot

	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	if err := s.writeTagIndex(batch, msg); err != nil {
		return err
	}

	if err := s.store.WriteThreadIndex(batch, channelID, threadRoot, action.GlobalSeq); err != nil {
		return err
	}
	threadMeta, err := s.updateThreadMeta(batch, threadRoot, data.Sender, timestamp)
	if err != nil {
		return err
	}

	s.broadcaster.BroadcastThreadMetaUpdated(channelID, threadRoot, threadMeta)

	logger.Printf("debug-parse", "  -> reply seq=%d channel=%s sender=%s replyTo=%d", msg.Seq, msg.Channel, msg.Sender, msg.ReplyTo)

	s.broadcaster.BroadcastMessage(msg)

	if isNewMember {
		if memberInfo := s.members.Get(channelID, accountID); memberInfo != nil {
			s.broadcaster.BroadcastMemberJoined(channelID, memberInfo)
		}
	}

	return nil
}

func (s *Syncer) decodeForumContent(channelID uint64, msg *Message) {
	info := s.channels.Get(channelID)
	if info == nil || info.Format != "forum" {
		return
	}
	decoded, err := base64.StdEncoding.DecodeString(msg.Content)
	if err != nil {
		logger.Printf("debug-parse", "  -> forum base64 decode failed seq=%d: %v", msg.Seq, err)
		return
	}
	title, body, tags, err := decodePostContent(decoded)
	if err != nil {
		logger.Printf("debug-parse", "  -> forum decode failed seq=%d: %v", msg.Seq, err)
		return
	}
	msg.Title = title
	msg.Body = body
	if len(tags) > 0 {
		msg.Tags = tags
	}
}

func (s *Syncer) writeTagIndex(batch *pebble.Batch, msg *Message) error {
	tuple, ok := tagTupleOf(msg.Tags)
	if !ok {
		return nil
	}
	return s.store.WriteTagIndex(batch, msg.ChannelID, tuple, msg.Seq)
}

func (s *Syncer) updateThreadMeta(batch *pebble.Batch, parentSeq uint64, sender string, timestamp string) (*ThreadMeta, error) {
	meta, err := s.store.GetThreadMetaFromBatch(batch, parentSeq)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		meta = &ThreadMeta{}
	}

	meta.ReplyCount++
	meta.LastReplyAt = timestamp

	found := false
	for _, p := range meta.Participants {
		if p == sender {
			found = true
			break
		}
	}
	if !found {
		meta.Participants = append(meta.Participants, sender)
	}

	return meta, s.store.WriteThreadMeta(batch, parentSeq, meta)
}

func (s *Syncer) processEdit(batch *pebble.Batch, action *actionstream.Action) error {
	var data editActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse edit action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	msg, err := s.store.GetMessageFromBatch(batch, data.Seq)
	if err != nil || msg == nil {
		logger.Printf("debug-parse", "  -> edit seq=%d: original message not found", data.Seq)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	if msg.ChannelID != channelID {
		logger.Printf("debug-parse", "  -> edit seq=%d: channel mismatch", data.Seq)
		return nil
	}

	if msg.Sender != data.Sender {
		logger.Printf("debug-parse", "  -> edit seq=%d: sender mismatch (only original sender can edit)", data.Seq)
		return nil
	}

	timestamp := chain.Uint32ToTime(action.BlockTime)
	oldTuple, hadTuple := tagTupleOf(msg.Tags)
	msg.Content = data.Content
	msg.EditedAt = timestamp
	msg.Mutations = append(msg.Mutations, action.GlobalSeq)
	msg.Title = ""
	msg.Body = ""
	msg.Tags = nil
	s.decodeForumContent(channelID, msg)
	if len(msg.Tags) == 0 && msg.ReplyTo > 0 {
		if parent, err := s.store.GetMessageFromBatch(batch, msg.ReplyTo); err == nil && parent != nil {
			msg.Tags = parent.Tags
		}
	}

	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	newTuple, hasTuple := tagTupleOf(msg.Tags)
	if hadTuple && (!hasTuple || newTuple != oldTuple) {
		if err := s.store.DeleteTagIndex(batch, channelID, oldTuple, msg.Seq); err != nil {
			return err
		}
	}
	if err := s.writeTagIndex(batch, msg); err != nil {
		return err
	}

	logger.Printf("debug-parse", "  -> edit seq=%d channel=%s sender=%s", data.Seq, data.Channel, data.Sender)

	s.broadcaster.BroadcastMessageEdited(msg)
	return nil
}

func (s *Syncer) processDel(batch *pebble.Batch, action *actionstream.Action) error {
	var data delActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse del action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	msg, err := s.store.GetMessageFromBatch(batch, data.Seq)
	if err != nil || msg == nil {
		logger.Printf("debug-parse", "  -> del seq=%d: original message not found", data.Seq)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	if msg.ChannelID != channelID {
		logger.Printf("debug-parse", "  -> del seq=%d: channel mismatch", data.Seq)
		return nil
	}

	isOwner := false
	if info := s.channels.Get(channelID); info != nil {
		isOwner = info.Owner == data.Sender
	}

	if msg.Sender != data.Sender && !isOwner {
		logger.Printf("debug-parse", "  -> del seq=%d: unauthorized (not sender or channel owner)", data.Seq)
		return nil
	}

	msg.Content = ""
	msg.Deleted = true
	msg.Mutations = append(msg.Mutations, action.GlobalSeq)

	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}

	if msg.ReplyTo > 0 {
		threadRoot := msg.ThreadRoot
		if threadRoot == 0 {
			threadRoot = msg.ReplyTo
		}
		meta, err := s.store.GetThreadMetaFromBatch(batch, threadRoot)
		if err == nil && meta != nil && meta.ReplyCount > 0 {
			meta.ReplyCount--
			s.store.WriteThreadMeta(batch, threadRoot, meta)
		}
	}

	logger.Printf("debug-parse", "  -> del seq=%d channel=%s by=%s", data.Seq, data.Channel, data.Sender)

	s.broadcaster.BroadcastMessageDeleted(msg.ChannelID, msg.Seq)
	return nil
}

func (s *Syncer) processReact(batch *pebble.Batch, action *actionstream.Action) error {
	var data reactActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse react action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	msg, err := s.store.GetMessageFromBatch(batch, data.Seq)
	if err != nil || msg == nil {
		logger.Printf("debug-parse", "  -> react seq=%d: original message not found", data.Seq)
		return nil
	}

	channelID := chain.StringToName(data.Channel)

	reactions, err := s.store.GetReactionsFromBatch(batch, data.Seq)
	if err != nil {
		return err
	}

	found := false
	for i, r := range reactions {
		if r.Emoji == data.Content {
			for _, s := range r.Senders {
				if s == data.Sender {
					return nil
				}
			}
			reactions[i].Senders = append(reactions[i].Senders, data.Sender)
			found = true
			break
		}
	}
	if !found {
		reactions = append(reactions, Reaction{Emoji: data.Content, Senders: []string{data.Sender}})
	}

	if err := s.store.WriteReactions(batch, data.Seq, reactions); err != nil {
		return err
	}

	logger.Printf("debug-parse", "  -> react seq=%d emoji=%s sender=%s", data.Seq, data.Content, data.Sender)
	s.broadcaster.BroadcastReactionAdded(channelID, data.Seq, data.Content, data.Sender)
	return nil
}

func (s *Syncer) processUnreact(batch *pebble.Batch, action *actionstream.Action) error {
	var data reactActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse unreact action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	msg, err := s.store.GetMessageFromBatch(batch, data.Seq)
	if err != nil || msg == nil {
		logger.Printf("debug-parse", "  -> unreact seq=%d: original message not found", data.Seq)
		return nil
	}

	channelID := chain.StringToName(data.Channel)

	reactions, err := s.store.GetReactionsFromBatch(batch, data.Seq)
	if err != nil {
		return err
	}

	found := false
	for i, r := range reactions {
		if r.Emoji == data.Content {
			for j, s := range r.Senders {
				if s == data.Sender {
					reactions[i].Senders = append(r.Senders[:j], r.Senders[j+1:]...)
					found = true
					break
				}
			}
			if found && len(reactions[i].Senders) == 0 {
				reactions = append(reactions[:i], reactions[i+1:]...)
			}
			break
		}
	}
	if !found {
		return nil
	}

	if err := s.store.WriteReactions(batch, data.Seq, reactions); err != nil {
		return err
	}

	logger.Printf("debug-parse", "  -> unreact seq=%d emoji=%s sender=%s", data.Seq, data.Content, data.Sender)
	s.broadcaster.BroadcastReactionRemoved(channelID, data.Seq, data.Content, data.Sender)
	return nil
}

func (s *Syncer) processCreate(batch *pebble.Batch, action *actionstream.Action) error {
	var data createActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse create action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	s.channels.SetOwner(channelID, data.Channel, data.Owner)

	info := &ChannelInfo{
		ID:    channelID,
		Name:  data.Channel,
		Owner: data.Owner,
	}
	if err := s.store.WriteChannel(batch, info); err != nil {
		return err
	}

	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    data.Owner,
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   "created this channel",
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)

	logger.Printf("debug-parse", "  -> create channel=%s owner=%s", data.Channel, data.Owner)
	return nil
}

func (s *Syncer) processSetFormat(batch *pebble.Batch, action *actionstream.Action) error {
	var data setformatActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse setformat action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	s.channels.SetFormat(channelID, data.Format)

	info := s.channels.Get(channelID)
	if info == nil {
		info = &ChannelInfo{ID: channelID, Name: data.Channel}
	}
	info.Format = data.Format
	if err := s.store.WriteChannel(batch, info); err != nil {
		return err
	}

	content := "removed format"
	if data.Format != "" {
		content = fmt.Sprintf("set format to %s", data.Format)
	}
	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    data.Owner,
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   content,
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)

	logger.Printf("debug-parse", "  -> setformat channel=%s format=%s", data.Channel, data.Format)
	return nil
}

func (s *Syncer) processSetHooks(batch *pebble.Batch, action *actionstream.Action) error {
	var data sethooksActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse sethooks action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	hooks := data.Hooks
	if hooks == nil {
		hooks = []string{}
	}
	s.channels.SetHooks(channelID, hooks)

	info := s.channels.Get(channelID)
	if info == nil {
		info = &ChannelInfo{ID: channelID, Name: data.Channel}
	}
	info.Hooks = hooks
	if err := s.store.WriteChannel(batch, info); err != nil {
		return err
	}

	content := "removed all hooks"
	if len(hooks) > 0 {
		content = fmt.Sprintf("updated hooks: %s", strings.Join(hooks, ", "))
	}
	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    data.Owner,
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   content,
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)

	logger.Printf("debug-parse", "  -> sethooks channel=%s hooks=%v", data.Channel, hooks)
	return nil
}

func (s *Syncer) processDestroy(batch *pebble.Batch, action *actionstream.Action) error {
	var data destroyActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse destroy action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)

	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    data.Owner,
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   "deleted this channel",
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)

	s.channels.Remove(channelID)
	s.members.Remove(channelID)

	if err := s.store.DeleteChannel(batch, channelID); err != nil {
		return err
	}
	if err := s.store.DeleteChannelMembers(batch, channelID); err != nil {
		return err
	}

	logger.Printf("debug-parse", "  -> destroy channel=%s", data.Channel)
	return nil
}

func (s *Syncer) processSetOwner(batch *pebble.Batch, action *actionstream.Action) error {
	var data setownerActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse setowner action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	s.channels.SetOwner(channelID, data.Channel, data.NewOwner)

	info := s.channels.Get(channelID)
	if info == nil {
		info = &ChannelInfo{ID: channelID, Name: data.Channel}
	}
	info.Owner = data.NewOwner
	if err := s.store.WriteChannel(batch, info); err != nil {
		return err
	}

	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    data.Owner,
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   fmt.Sprintf("transferred ownership to %s", data.NewOwner),
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)

	logger.Printf("debug-parse", "  -> setowner channel=%s newowner=%s", data.Channel, data.NewOwner)
	return nil
}

type hookAccountActionData struct {
	Channel string `json:"channel"`
	Account string `json:"account"`
}

type setgateActionData struct {
	Channel       string `json:"channel"`
	TokenContract string `json:"token_contract"`
	MinBalance    string `json:"min_balance"`
}

type removegateActionData struct {
	Channel       string `json:"channel"`
	TokenContract string `json:"token_contract"`
}

func (s *Syncer) hookSender(channelID uint64, contractName string) string {
	if info := s.channels.Get(channelID); info != nil {
		return info.Owner
	}
	return contractName
}

func (s *Syncer) processAllow(batch *pebble.Batch, action *actionstream.Action) error {
	var data hookAccountActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse allow action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    s.hookSender(channelID, action.Contract),
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   fmt.Sprintf("allowed %s", data.Account),
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)
	return nil
}

func (s *Syncer) processDisallow(batch *pebble.Batch, action *actionstream.Action) error {
	var data hookAccountActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse disallow action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    s.hookSender(channelID, action.Contract),
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   fmt.Sprintf("removed %s from allowlist", data.Account),
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)
	return nil
}

func (s *Syncer) processBlock(batch *pebble.Batch, action *actionstream.Action) error {
	var data hookAccountActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse block action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    s.hookSender(channelID, action.Contract),
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   fmt.Sprintf("blocked %s", data.Account),
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)
	return nil
}

func (s *Syncer) processUnblock(batch *pebble.Batch, action *actionstream.Action) error {
	var data hookAccountActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse unblock action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    s.hookSender(channelID, action.Contract),
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   fmt.Sprintf("unblocked %s", data.Account),
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)
	return nil
}

func (s *Syncer) processSetGate(batch *pebble.Batch, action *actionstream.Action) error {
	var data setgateActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse setgate action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    s.hookSender(channelID, action.Contract),
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   fmt.Sprintf("set token gate: %s on %s", data.MinBalance, data.TokenContract),
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)
	return nil
}

func (s *Syncer) processRemoveGate(batch *pebble.Batch, action *actionstream.Action) error {
	var data removegateActionData
	if err := json.Unmarshal(action.ActionData, &data); err != nil {
		logger.Printf("sync", "Failed to parse removegate action data seq=%d: %v", action.GlobalSeq, err)
		return nil
	}

	channelID := chain.StringToName(data.Channel)
	msg := &Message{
		Seq:       action.GlobalSeq,
		BlockNum:  action.BlockNum,
		Timestamp: chain.Uint32ToTime(action.BlockTime),
		Sender:    s.hookSender(channelID, action.Contract),
		Channel:   data.Channel,
		ChannelID: channelID,
		Content:   fmt.Sprintf("removed token gate: %s", data.TokenContract),
		Type:      "system",
	}
	if err := s.store.WriteMessage(batch, msg); err != nil {
		return err
	}
	s.broadcaster.BroadcastMessage(msg)
	return nil
}
