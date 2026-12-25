package main

import (
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/actionstream"
	"github.com/greymass/roborovski/libraries/chain"
)

func (e *testEnv) apply(t *testing.T, actions ...*actionstream.Action) {
	t.Helper()
	for _, action := range actions {
		batch := e.store.NewBatch()
		if err := e.syncer.processAction(batch, action); err != nil {
			t.Fatal(err)
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			t.Fatal(err)
		}
	}
}

func (e *testEnv) syncerFor(contract string) {
	e.syncer.cfg = &Config{MsgContract: contract}
}

func reloadChannels(store *Store) *ChannelCache {
	c := NewChannelCache()
	c.LoadFromStore(store)
	return c
}

func TestDestroyedChannelStaysGoneAfterRestart(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	env.syncerFor("msg")

	channelID := chain.StringToName("chan.drops")
	env.apply(t,
		makeAction(10, "create", createActionData{Owner: "drops", Channel: "chan.drops"}),
		makeAction(11, "send", sendActionData{Sender: "drops", Channel: "chan.drops", Content: "hi"}),
		makeAction(12, "destroy", destroyActionData{Owner: "drops", Channel: "chan.drops"}),
	)

	if env.channels.Get(channelID) != nil {
		t.Fatal("destroyed channel still listed before restart")
	}
	if got := reloadChannels(env.store).Get(channelID); got != nil {
		t.Fatalf("destroyed channel listed after restart: %+v", got)
	}
}

func TestRecreatedChannelStartsEmpty(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	env.syncerFor("msg")

	channelID := chain.StringToName("general")
	env.apply(t,
		makeAction(10, "create", createActionData{Owner: "alice", Channel: "general"}),
		makeAction(11, "send", sendActionData{Sender: "alice", Channel: "general", Content: "old"}),
		makeAction(12, "destroy", destroyActionData{Owner: "alice", Channel: "general"}),
		makeAction(13, "create", createActionData{Owner: "bob", Channel: "general"}),
	)

	msgs, err := env.store.GetMessagesByChannel(channelID, 0, 0, 100, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || msgs[0].Seq != 13 {
		t.Fatalf("expected only the new channel's create message, got %+v", msgs)
	}

	info := reloadChannels(env.store).Get(channelID)
	if info == nil || info.Owner != "bob" || info.MessageCount != 0 {
		t.Fatalf("expected bob's empty channel after restart, got %+v", info)
	}
}

func TestChannelStatsMatchAcrossRestart(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	env.syncerFor("msg")

	send := makeAction(13, "send", sendActionData{Sender: "alice", Channel: "governance", Content: "post"})
	send.BlockTime += 10
	gate := makeHookAction(14, "tokenreq.msg", "setgate", map[string]any{"channel": "governance"})
	gate.BlockTime += 20

	channelID := chain.StringToName("governance")
	env.apply(t,
		makeAction(10, "create", createActionData{Owner: "alice", Channel: "governance"}),
		makeAction(11, "setformat", setformatActionData{Owner: "alice", Channel: "governance", Format: "forum.msg"}),
		makeAction(12, "sethooks", sethooksActionData{Owner: "alice", Channel: "governance", Hooks: []string{"tokenreq.msg"}}),
		send,
		gate,
	)

	live := env.channels.Get(channelID)
	restarted := reloadChannels(env.store).Get(channelID)
	if live == nil || restarted == nil {
		t.Fatalf("channel missing: live=%+v restarted=%+v", live, restarted)
	}
	if live.MessageCount != 1 {
		t.Fatalf("expected live count 1, got %d", live.MessageCount)
	}
	if restarted.MessageCount != live.MessageCount {
		t.Errorf("message_count %d after restart, %d live", restarted.MessageCount, live.MessageCount)
	}
	if restarted.LastMessageAt != live.LastMessageAt {
		t.Errorf("last_message_at %q after restart, %q live", restarted.LastMessageAt, live.LastMessageAt)
	}
}
