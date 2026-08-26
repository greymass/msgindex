package main

import (
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/chain"
)

func TestProcessReplyCreatesThreadIndex(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread root",
	})

	action := makeAction(20, "reply", replyActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
		Content: "first reply",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processReply(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(20)
	if err != nil {
		t.Fatal(err)
	}
	if msg == nil {
		t.Fatal("expected reply message to be stored")
	}
	if msg.ReplyTo != 10 {
		t.Errorf("expected ReplyTo=10, got %d", msg.ReplyTo)
	}

	replies, err := env.store.GetThreadReplies(channelID, 10, 0, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(replies) != 1 {
		t.Fatalf("expected 1 reply, got %d", len(replies))
	}
	if replies[0].Seq != 20 {
		t.Errorf("expected reply seq=20, got %d", replies[0].Seq)
	}
}

func TestProcessReplyUpdatesThreadMeta(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread root",
	})

	action1 := makeAction(20, "reply", replyActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
		Content: "first reply",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processReply(batch, action1); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	meta, err := env.store.GetThreadMeta(10)
	if err != nil {
		t.Fatal(err)
	}
	if meta == nil {
		t.Fatal("expected thread meta to exist")
	}
	if meta.ReplyCount != 1 {
		t.Errorf("expected reply_count=1, got %d", meta.ReplyCount)
	}
	if len(meta.Participants) != 1 || meta.Participants[0] != "bob" {
		t.Errorf("expected participants=[bob], got %v", meta.Participants)
	}

	action2 := makeAction(30, "reply", replyActionData{
		Sender:  "charlie",
		Channel: "general",
		Seq:     10,
		Content: "second reply",
	})

	batch = env.store.NewBatch()
	if err := env.syncer.processReply(batch, action2); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	meta, err = env.store.GetThreadMeta(10)
	if err != nil {
		t.Fatal(err)
	}
	if meta.ReplyCount != 2 {
		t.Errorf("expected reply_count=2, got %d", meta.ReplyCount)
	}
	if len(meta.Participants) != 2 {
		t.Errorf("expected 2 participants, got %d", len(meta.Participants))
	}
}

func TestProcessReplyDuplicateParticipant(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread root",
	})

	for i, seq := range []uint64{20, 30} {
		action := makeAction(seq, "reply", replyActionData{
			Sender:  "bob",
			Channel: "general",
			Seq:     10,
			Content: "reply " + string(rune('1'+i)),
		})
		batch := env.store.NewBatch()
		if err := env.syncer.processReply(batch, action); err != nil {
			t.Fatal(err)
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			t.Fatal(err)
		}
	}

	meta, err := env.store.GetThreadMeta(10)
	if err != nil {
		t.Fatal(err)
	}
	if meta.ReplyCount != 2 {
		t.Errorf("expected reply_count=2, got %d", meta.ReplyCount)
	}
	if len(meta.Participants) != 1 {
		t.Errorf("expected 1 participant (bob), got %d", len(meta.Participants))
	}
}

func TestDelReplyDecrementsThreadMeta(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread root",
	})

	replyAction := makeAction(20, "reply", replyActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
		Content: "reply to delete",
	})
	batch := env.store.NewBatch()
	if err := env.syncer.processReply(batch, replyAction); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	meta, _ := env.store.GetThreadMeta(10)
	if meta.ReplyCount != 1 {
		t.Fatalf("expected reply_count=1 before delete, got %d", meta.ReplyCount)
	}

	delAction := makeAction(100, "del", delActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     20,
	})
	batch = env.store.NewBatch()
	if err := env.syncer.processDel(batch, delAction); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	meta, _ = env.store.GetThreadMeta(10)
	if meta.ReplyCount != 0 {
		t.Errorf("expected reply_count=0 after delete, got %d", meta.ReplyCount)
	}
}

func TestGetThreadRepliesPagination(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread root",
	})

	for i := uint64(0); i < 5; i++ {
		action := makeAction(20+i, "reply", replyActionData{
			Sender:  "bob",
			Channel: "general",
			Seq:     10,
			Content: "reply",
		})
		batch := env.store.NewBatch()
		if err := env.syncer.processReply(batch, action); err != nil {
			t.Fatal(err)
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			t.Fatal(err)
		}
	}

	replies, err := env.store.GetThreadReplies(channelID, 10, 0, 0, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(replies) != 3 {
		t.Fatalf("expected 3 replies with limit=3, got %d", len(replies))
	}
	if replies[0].Seq != 22 || replies[1].Seq != 23 || replies[2].Seq != 24 {
		t.Errorf("expected last 3 replies [22,23,24], got [%d,%d,%d]", replies[0].Seq, replies[1].Seq, replies[2].Seq)
	}

	replies, err = env.store.GetThreadReplies(channelID, 10, 22, 0, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(replies) != 2 {
		t.Fatalf("expected 2 replies before seq=22, got %d", len(replies))
	}
	if replies[0].Seq != 20 || replies[1].Seq != 21 {
		t.Errorf("expected [20,21], got [%d,%d]", replies[0].Seq, replies[1].Seq)
	}

	replies, err = env.store.GetThreadReplies(channelID, 10, 0, 21, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(replies) != 3 {
		t.Fatalf("expected 3 replies after seq=21, got %d", len(replies))
	}
	if replies[0].Seq != 22 {
		t.Errorf("expected first reply seq=22, got %d", replies[0].Seq)
	}
}

func TestGetThreadsByChannel(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")

	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread 1",
	})

	env.writeMessage(t, &Message{
		Seq:       15,
		BlockNum:  51,
		Timestamp: "1700000010",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "created this channel",
		Type:      "system",
	})

	env.writeMessage(t, &Message{
		Seq:       20,
		BlockNum:  52,
		Timestamp: "1700000020",
		Sender:    "bob",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread 2",
	})

	replyAction := makeAction(25, "reply", replyActionData{
		Sender:  "charlie",
		Channel: "general",
		Seq:     10,
		Content: "reply to thread 1",
	})
	batch := env.store.NewBatch()
	if err := env.syncer.processReply(batch, replyAction); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	threads, err := env.store.GetThreadsByChannel(channelID, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(threads) != 2 {
		t.Fatalf("expected 2 threads (excluding system msg and reply), got %d", len(threads))
	}
	if threads[0].Seq != 10 || threads[1].Seq != 20 {
		t.Errorf("expected threads [10, 20], got [%d, %d]", threads[0].Seq, threads[1].Seq)
	}
}

func TestGetThreadsByChannelPagination(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")

	for i := uint64(0); i < 5; i++ {
		env.writeMessage(t, &Message{
			Seq:       10 + i*10,
			BlockNum:  uint32(50 + i),
			Timestamp: "1700000000",
			Sender:    "alice",
			Channel:   "general",
			ChannelID: channelID,
			Content:   "thread",
		})
	}

	threads, err := env.store.GetThreadsByChannel(channelID, 0, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(threads) != 3 {
		t.Fatalf("expected 3 threads, got %d", len(threads))
	}

	threads, err = env.store.GetThreadsByChannel(channelID, threads[0].Seq, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(threads) != 2 {
		t.Fatalf("expected 2 threads in second page, got %d", len(threads))
	}
}

func TestResolveThreadMeta(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread root",
	})

	for i, sender := range []string{"bob", "charlie", "bob"} {
		action := makeAction(uint64(20+i), "reply", replyActionData{
			Sender:  sender,
			Channel: "general",
			Seq:     10,
			Content: "reply",
		})
		batch := env.store.NewBatch()
		if err := env.syncer.processReply(batch, action); err != nil {
			t.Fatal(err)
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			t.Fatal(err)
		}
	}

	messages := []Message{
		{Seq: 10},
		{Seq: 20},
	}
	env.store.ResolveThreadMeta(messages)

	if messages[0].ThreadReplyCount != 3 {
		t.Errorf("expected thread_reply_count=3, got %d", messages[0].ThreadReplyCount)
	}
	if messages[0].ThreadParticipantCount != 2 {
		t.Errorf("expected thread_participant_count=2, got %d", messages[0].ThreadParticipantCount)
	}
	if messages[1].ThreadReplyCount != 0 {
		t.Errorf("expected non-root to have thread_reply_count=0, got %d", messages[1].ThreadReplyCount)
	}
}

func TestEmptyThreadHasNoMeta(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	meta, err := env.store.GetThreadMeta(999)
	if err != nil {
		t.Fatal(err)
	}
	if meta != nil {
		t.Error("expected nil meta for nonexistent thread")
	}
}

func TestGetThreadRepliesEmpty(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	replies, err := env.store.GetThreadReplies(channelID, 999, 0, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(replies) != 0 {
		t.Errorf("expected 0 replies for nonexistent thread, got %d", len(replies))
	}
}

func TestGetThreadRepliesExcludesDeleted(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread root",
	})

	replyAction := makeAction(20, "reply", replyActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
		Content: "reply to delete",
	})
	batch := env.store.NewBatch()
	if err := env.syncer.processReply(batch, replyAction); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	delAction := makeAction(100, "del", delActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     20,
	})
	batch = env.store.NewBatch()
	if err := env.syncer.processDel(batch, delAction); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	replies, err := env.store.GetThreadReplies(channelID, 10, 0, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(replies) != 0 {
		t.Errorf("expected 0 non-deleted replies, got %d", len(replies))
	}

	replies, err = env.store.GetThreadReplies(channelID, 10, 0, 0, 50, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(replies) != 1 {
		t.Errorf("expected 1 reply with includeDeleted=true, got %d", len(replies))
	}
}

func TestBroadcastThreadMetaUpdated(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	sendChan := make(chan any, 100)
	env.broadcaster.Subscribe("test-sub", channelID, sendChan, false)

	for len(sendChan) > 0 {
		<-sendChan
	}

	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread root",
	})

	action := makeAction(20, "reply", replyActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
		Content: "first reply",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processReply(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	var foundThreadUpdate bool
	for len(sendChan) > 0 {
		msg := <-sendChan
		if m, ok := msg.(map[string]any); ok {
			if m["type"] == "thread_metadata_updated" {
				foundThreadUpdate = true
				if m["thread_seq"] != uint64(10) {
					t.Errorf("expected thread_seq=10, got %v", m["thread_seq"])
				}
				if m["reply_count"] != 1 {
					t.Errorf("expected reply_count=1, got %v", m["reply_count"])
				}
				if m["participant_count"] != 1 {
					t.Errorf("expected participant_count=1, got %v", m["participant_count"])
				}
			}
		}
	}

	if !foundThreadUpdate {
		t.Error("expected thread_metadata_updated broadcast")
	}
}

func TestDeletedThreadRootExcludedFromThreadList(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")

	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "thread to delete",
	})

	env.writeMessage(t, &Message{
		Seq:       20,
		BlockNum:  51,
		Timestamp: "1700000010",
		Sender:    "bob",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "surviving thread",
	})

	delAction := makeAction(100, "del", delActionData{
		Sender:  "alice",
		Channel: "general",
		Seq:     10,
	})
	batch := env.store.NewBatch()
	if err := env.syncer.processDel(batch, delAction); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	threads, err := env.store.GetThreadsByChannel(channelID, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(threads) != 1 {
		t.Fatalf("expected 1 thread (deleted excluded), got %d", len(threads))
	}
	if threads[0].Seq != 20 {
		t.Errorf("expected surviving thread seq=20, got %d", threads[0].Seq)
	}
}
