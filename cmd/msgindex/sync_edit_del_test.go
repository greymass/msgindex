package main

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/actionstream"
	"github.com/greymass/roborovski/libraries/chain"
)

type testEnv struct {
	store       *Store
	channels    *ChannelCache
	members     *MemberCache
	broadcaster *Broadcaster
	syncer      *Syncer
	tmpDir      string
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	dir, err := os.MkdirTemp("", "msgindex-test-*")
	if err != nil {
		t.Fatal(err)
	}

	store, err := NewStore(dir, false)
	if err != nil {
		os.RemoveAll(dir)
		t.Fatal(err)
	}

	channels := NewChannelCache()
	members := NewMemberCache()
	broadcaster := NewBroadcaster(store, members, 50)

	syncer := &Syncer{
		store:       store,
		channels:    channels,
		members:     members,
		broadcaster: broadcaster,
	}

	return &testEnv{
		store:       store,
		channels:    channels,
		members:     members,
		broadcaster: broadcaster,
		syncer:      syncer,
		tmpDir:      dir,
	}
}

func (e *testEnv) cleanup() {
	e.store.Close()
	os.RemoveAll(e.tmpDir)
}

func (e *testEnv) writeMessage(t *testing.T, msg *Message) {
	t.Helper()
	batch := e.store.NewBatch()
	if err := e.store.WriteMessage(batch, msg); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}
}

func makeAction(globalSeq uint64, actionName string, data any) *actionstream.Action {
	raw, _ := json.Marshal(data)
	return &actionstream.Action{
		GlobalSeq:  globalSeq,
		BlockNum:   100,
		BlockTime:  788918400,
		Contract:   "msg",
		Action:     actionName,
		Receiver:   "msg",
		ActionData: raw,
	}
}

func makeHookAction(globalSeq uint64, contract, actionName string, data any) *actionstream.Action {
	raw, _ := json.Marshal(data)
	return &actionstream.Action{
		GlobalSeq:  globalSeq,
		BlockNum:   100,
		BlockTime:  788918400,
		Contract:   contract,
		Action:     actionName,
		Receiver:   contract,
		ActionData: raw,
	}
}

func TestProcessEdit(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "2025-01-01T00:00:00.000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "hello world",
	})

	action := makeAction(100, "edit", editActionData{
		Sender:  "alice",
		Channel: "general",
		Seq:     10,
		Content: "hello updated",
	})

	batch := env.store.NewBatch()
	err := env.syncer.processEdit(batch, action)
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Content != "hello updated" {
		t.Errorf("expected content 'hello updated', got %q", msg.Content)
	}
	if msg.EditedAt == "" {
		t.Error("expected EditedAt to be set")
	}
	if len(msg.Mutations) != 1 || msg.Mutations[0] != 100 {
		t.Errorf("expected Mutations [100], got %v", msg.Mutations)
	}
}

func TestProcessEditMultiple(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "2025-01-01T00:00:00.000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "v1",
	})

	for i, content := range []string{"v2", "v3", "v4"} {
		action := makeAction(uint64(100+i), "edit", editActionData{
			Sender:  "alice",
			Channel: "general",
			Seq:     10,
			Content: content,
		})
		batch := env.store.NewBatch()
		if err := env.syncer.processEdit(batch, action); err != nil {
			t.Fatal(err)
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			t.Fatal(err)
		}
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Content != "v4" {
		t.Errorf("expected content 'v4', got %q", msg.Content)
	}
	if len(msg.Mutations) != 3 {
		t.Fatalf("expected 3 mutations, got %d", len(msg.Mutations))
	}
	for i, expected := range []uint64{100, 101, 102} {
		if msg.Mutations[i] != expected {
			t.Errorf("mutations[%d] = %d, want %d", i, msg.Mutations[i], expected)
		}
	}
}

func TestProcessEditWrongSender(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "2025-01-01T00:00:00.000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "original",
	})

	action := makeAction(100, "edit", editActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
		Content: "hacked",
	})

	batch := env.store.NewBatch()
	err := env.syncer.processEdit(batch, action)
	if err != nil {
		t.Fatal(err)
	}
	batch.Commit(pebble.Sync)

	msg, _ := env.store.GetMessage(10)
	if msg.Content != "original" {
		t.Errorf("edit by wrong sender should be ignored, got content %q", msg.Content)
	}
	if len(msg.Mutations) != 0 {
		t.Errorf("expected no mutations, got %v", msg.Mutations)
	}
}

func TestProcessEditWrongChannel(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "2025-01-01T00:00:00.000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "original",
	})

	action := makeAction(100, "edit", editActionData{
		Sender:  "alice",
		Channel: "other",
		Seq:     10,
		Content: "hacked",
	})

	batch := env.store.NewBatch()
	env.syncer.processEdit(batch, action)
	batch.Commit(pebble.Sync)

	msg, _ := env.store.GetMessage(10)
	if msg.Content != "original" {
		t.Errorf("edit with wrong channel should be ignored, got content %q", msg.Content)
	}
}

func TestProcessEditMissingMessage(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	action := makeAction(100, "edit", editActionData{
		Sender:  "alice",
		Channel: "general",
		Seq:     999,
		Content: "edit nonexistent",
	})

	batch := env.store.NewBatch()
	err := env.syncer.processEdit(batch, action)
	if err != nil {
		t.Fatalf("expected nil error for missing message, got %v", err)
	}
}

func TestProcessDel(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "2025-01-01T00:00:00.000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "hello world",
	})

	action := makeAction(100, "del", delActionData{
		Sender:  "alice",
		Channel: "general",
		Seq:     10,
	})

	batch := env.store.NewBatch()
	err := env.syncer.processDel(batch, action)
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Content != "" {
		t.Errorf("expected empty content after delete, got %q", msg.Content)
	}
	if !msg.Deleted {
		t.Error("expected Deleted to be true")
	}
	if len(msg.Mutations) != 1 || msg.Mutations[0] != 100 {
		t.Errorf("expected Mutations [100], got %v", msg.Mutations)
	}
}

func TestProcessDelByChannelOwner(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "bob")

	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "2025-01-01T00:00:00.000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "hello world",
	})

	action := makeAction(100, "del", delActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
	})

	batch := env.store.NewBatch()
	err := env.syncer.processDel(batch, action)
	if err != nil {
		t.Fatal(err)
	}
	batch.Commit(pebble.Sync)

	msg, _ := env.store.GetMessage(10)
	if !msg.Deleted {
		t.Error("channel owner should be able to delete")
	}
	if msg.Content != "" {
		t.Errorf("expected empty content after owner delete, got %q", msg.Content)
	}
}

func TestProcessDelWrongSender(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "charlie")

	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "2025-01-01T00:00:00.000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "hello world",
	})

	action := makeAction(100, "del", delActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
	})

	batch := env.store.NewBatch()
	env.syncer.processDel(batch, action)
	batch.Commit(pebble.Sync)

	msg, _ := env.store.GetMessage(10)
	if msg.Deleted {
		t.Error("delete by non-sender non-owner should be ignored")
	}
	if msg.Content != "hello world" {
		t.Errorf("content should be unchanged, got %q", msg.Content)
	}
}

func TestProcessDelWrongChannel(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "2025-01-01T00:00:00.000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "hello world",
	})

	action := makeAction(100, "del", delActionData{
		Sender:  "alice",
		Channel: "other",
		Seq:     10,
	})

	batch := env.store.NewBatch()
	env.syncer.processDel(batch, action)
	batch.Commit(pebble.Sync)

	msg, _ := env.store.GetMessage(10)
	if msg.Deleted {
		t.Error("delete with wrong channel should be ignored")
	}
}

func TestProcessDelMissingMessage(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	action := makeAction(100, "del", delActionData{
		Sender:  "alice",
		Channel: "general",
		Seq:     999,
	})

	batch := env.store.NewBatch()
	err := env.syncer.processDel(batch, action)
	if err != nil {
		t.Fatalf("expected nil error for missing message, got %v", err)
	}
}

func TestProcessCreateSystemMessage(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	action := makeAction(50, "create", createActionData{
		Owner:   "alice",
		Channel: "general",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processCreate(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(50)
	if err != nil {
		t.Fatal(err)
	}
	if msg == nil {
		t.Fatal("expected system message to be stored")
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "created this channel" {
		t.Errorf("expected content 'created this channel', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
	if msg.Channel != "general" {
		t.Errorf("expected channel 'general', got %q", msg.Channel)
	}
}

func TestProcessSetHooksSystemMessage(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	action := makeAction(51, "sethooks", sethooksActionData{
		Owner:   "alice",
		Channel: "general",
		Hooks:   []string{"tokenreq", "allowlist"},
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSetHooks(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(51)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "updated hooks: tokenreq, allowlist" {
		t.Errorf("expected 'updated hooks: tokenreq, allowlist', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
}

func TestProcessSetHooksEmptySystemMessage(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	action := makeAction(52, "sethooks", sethooksActionData{
		Owner:   "alice",
		Channel: "general",
		Hooks:   []string{},
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSetHooks(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(52)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Content != "removed all hooks" {
		t.Errorf("expected 'removed all hooks', got %q", msg.Content)
	}
}

func TestProcessSetFormatSystemMessage(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	action := makeAction(53, "setformat", setformatActionData{
		Owner:   "alice",
		Channel: "general",
		Format:  "chat",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSetFormat(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(53)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "set format to chat" {
		t.Errorf("expected 'set format to chat', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
}

func TestProcessSetFormatClearedSystemMessage(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	action := makeAction(54, "setformat", setformatActionData{
		Owner:   "alice",
		Channel: "general",
		Format:  "",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSetFormat(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(54)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Content != "removed format" {
		t.Errorf("expected 'removed format', got %q", msg.Content)
	}
}

func TestProcessDestroySystemMessage(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeAction(55, "destroy", destroyActionData{
		Owner:   "alice",
		Channel: "general",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processDestroy(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(55)
	if err != nil {
		t.Fatal(err)
	}
	if msg == nil {
		t.Fatal("expected system message to be stored")
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "deleted this channel" {
		t.Errorf("expected 'deleted this channel', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
}

func TestProcessAllow(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeHookAction(60, "allowlist", "allow", hookAccountActionData{
		Channel: "general",
		Account: "bob",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processAllow(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(60)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "allowed bob" {
		t.Errorf("expected 'allowed bob', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
	if msg.Channel != "general" {
		t.Errorf("expected channel 'general', got %q", msg.Channel)
	}
}

func TestProcessDisallow(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeHookAction(61, "allowlist", "disallow", hookAccountActionData{
		Channel: "general",
		Account: "bob",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processDisallow(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(61)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "removed bob from allowlist" {
		t.Errorf("expected 'removed bob from allowlist', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
}

func TestProcessBlockAction(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeHookAction(62, "blocklist", "block", hookAccountActionData{
		Channel: "general",
		Account: "bob",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processBlock(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(62)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "blocked bob" {
		t.Errorf("expected 'blocked bob', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
}

func TestProcessUnblock(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeHookAction(63, "blocklist", "unblock", hookAccountActionData{
		Channel: "general",
		Account: "bob",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processUnblock(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(63)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "unblocked bob" {
		t.Errorf("expected 'unblocked bob', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
}

func TestProcessSetGate(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeHookAction(64, "tokenreq", "setgate", setgateActionData{
		Channel:       "general",
		TokenContract: "eosio.token",
		MinBalance:    "100.0000 EOS",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSetGate(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(64)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "set token gate: 100.0000 EOS on eosio.token" {
		t.Errorf("expected 'set token gate: 100.0000 EOS on eosio.token', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
}

func TestProcessRemoveGate(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeHookAction(65, "tokenreq", "removegate", removegateActionData{
		Channel:       "general",
		TokenContract: "eosio.token",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processRemoveGate(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(65)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "removed token gate: eosio.token" {
		t.Errorf("expected 'removed token gate: eosio.token', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
}

func TestProcessSetOwner(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeAction(56, "setowner", setownerActionData{
		Owner:    "alice",
		Channel:  "general",
		NewOwner: "bob",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSetOwner(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(56)
	if err != nil {
		t.Fatal(err)
	}
	if msg == nil {
		t.Fatal("expected system message to be stored")
	}
	if msg.Type != "system" {
		t.Errorf("expected type 'system', got %q", msg.Type)
	}
	if msg.Content != "transferred ownership to bob" {
		t.Errorf("expected 'transferred ownership to bob', got %q", msg.Content)
	}
	if msg.Sender != "alice" {
		t.Errorf("expected sender 'alice', got %q", msg.Sender)
	}
	if msg.Channel != "general" {
		t.Errorf("expected channel 'general', got %q", msg.Channel)
	}

	info := env.channels.Get(channelID)
	if info == nil {
		t.Fatal("expected channel to exist in cache")
	}
	if info.Owner != "bob" {
		t.Errorf("expected channel owner 'bob', got %q", info.Owner)
	}
}

func TestHookSenderFallback(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	action := makeHookAction(66, "allowlist", "allow", hookAccountActionData{
		Channel: "unknown",
		Account: "bob",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processAllow(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(66)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Sender != "allowlist" {
		t.Errorf("expected fallback sender 'allowlist', got %q", msg.Sender)
	}
}
