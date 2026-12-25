package main

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/chain"
)

func forumChannel(env *testEnv, name, owner string) uint64 {
	channelID := chain.StringToName(name)
	env.channels.SetOwner(channelID, name, owner)
	env.channels.SetFormat(channelID, "forum")
	return channelID
}

func (e *testEnv) sendPost(t *testing.T, seq uint64, sender, channel, body string, tags []string) {
	t.Helper()
	content := packPostContent("title", body, tags)
	action := makeAction(seq, "send", sendActionData{
		Sender:  sender,
		Channel: channel,
		Content: base64.StdEncoding.EncodeToString(content),
	})
	batch := e.store.NewBatch()
	if err := e.syncer.processSend(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}
}

func (e *testEnv) editPost(t *testing.T, seq, target uint64, sender, channel, body string, tags []string) {
	t.Helper()
	content := packPostContent("title", body, tags)
	action := makeAction(seq, "edit", editActionData{
		Sender:  sender,
		Channel: channel,
		Seq:     target,
		Content: base64.StdEncoding.EncodeToString(content),
	})
	batch := e.store.NewBatch()
	if err := e.syncer.processEdit(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}
}

func (e *testEnv) delPost(t *testing.T, seq, target uint64, sender, channel string) {
	t.Helper()
	action := makeAction(seq, "del", delActionData{Sender: sender, Channel: channel, Seq: target})
	batch := e.store.NewBatch()
	if err := e.syncer.processDel(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}
}

func (e *testEnv) replyPost(t *testing.T, seq, parent uint64, sender, channel, body string) {
	t.Helper()
	content := packPostContent("", body, nil)
	action := makeAction(seq, "reply", replyActionData{
		Sender:  sender,
		Channel: channel,
		Seq:     parent,
		Content: base64.StdEncoding.EncodeToString(content),
	})
	batch := e.store.NewBatch()
	if err := e.syncer.processReply(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}
}

func seqsOf(messages []Message) []uint64 {
	out := make([]uint64, len(messages))
	for i, m := range messages {
		out[i] = m.Seq
	}
	return out
}

func mustTuple(t *testing.T, tags ...string) TagTuple {
	t.Helper()
	tuple, ok := tagTupleOf(tags)
	if !ok {
		t.Fatalf("no tuple for %v", tags)
	}
	return tuple
}

func TestTagTupleOf(t *testing.T) {
	if _, ok := tagTupleOf(nil); ok {
		t.Error("expected no tuple for empty tags")
	}
	short := mustTuple(t, "msig", "greymass")
	if short[2] != 0 {
		t.Errorf("expected zero third position, got %d", short[2])
	}
	if got := short.Strings(); len(got) != 2 || got[0] != "msig" || got[1] != "greymass" {
		t.Errorf("unexpected Strings(): %v", got)
	}
	long := mustTuple(t, "msig", "greymass", "vp42", "extra", "more")
	if long != mustTuple(t, "msig", "greymass", "vp42") {
		t.Error("expected tags after the third to be ignored")
	}
}

func TestSendIndexesTuple(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")

	env.sendPost(t, 10, "alice", "governance", "first", []string{"msig", "greymass", "vp42"})
	env.sendPost(t, 11, "bob", "governance", "other topic", []string{"topic", "sentiment", "vp42"})
	env.sendPost(t, 12, "carol", "governance", "no tags", nil)
	env.sendPost(t, 13, "dave", "governance", "second", []string{"msig", "greymass", "vp42", "extra"})

	msgs, err := env.store.GetMessagesByTags(channelID, mustTuple(t, "msig", "greymass", "vp42"), 0, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := seqsOf(msgs); len(got) != 2 || got[0] != 10 || got[1] != 13 {
		t.Errorf("expected [10 13], got %v", got)
	}

	msgs, err = env.store.GetMessagesByTags(channelID, mustTuple(t, "topic", "sentiment", "vp42"), 0, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 11 {
		t.Errorf("expected [11], got %v", got)
	}

	msgs, err = env.store.GetMessagesByTags(channelID, mustTuple(t, "msig", "greymass"), 0, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 0 {
		t.Errorf("expected a two-tag query to miss three-tag posts, got %v", seqsOf(msgs))
	}
}

func TestShortTupleIndexed(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")

	env.sendPost(t, 10, "alice", "governance", "one tag", []string{"general"})
	env.sendPost(t, 11, "bob", "governance", "two tags", []string{"general", "news"})

	msgs, err := env.store.GetMessagesByTags(channelID, mustTuple(t, "general"), 0, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 10 {
		t.Errorf("expected [10], got %v", got)
	}
}

func TestNonForumChannelNotIndexed(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := chain.StringToName("chat")
	env.channels.SetOwner(channelID, "chat", "alice")

	env.sendPost(t, 10, "alice", "chat", "plain", []string{"msig", "a", "b"})

	msgs, err := env.store.GetMessagesByTags(channelID, mustTuple(t, "msig", "a", "b"), 0, 0, 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 0 {
		t.Errorf("expected no index entries on a non-forum channel, got %v", seqsOf(msgs))
	}
}

func TestTagQueryPagination(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")
	tuple := mustTuple(t, "msig", "greymass", "vp42")

	for seq := uint64(10); seq < 20; seq++ {
		env.sendPost(t, seq, "alice", "governance", "post", []string{"msig", "greymass", "vp42"})
	}

	page, err := env.store.GetMessagesByTags(channelID, tuple, 0, 0, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := seqsOf(page); len(got) != 3 || got[0] != 17 || got[2] != 19 {
		t.Errorf("newest page: expected [17 18 19], got %v", got)
	}

	page, err = env.store.GetMessagesByTags(channelID, tuple, 17, 0, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := seqsOf(page); len(got) != 3 || got[0] != 14 || got[2] != 16 {
		t.Errorf("before=17: expected [14 15 16], got %v", got)
	}

	page, err = env.store.GetMessagesByTags(channelID, tuple, 0, 16, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := seqsOf(page); len(got) != 3 || got[0] != 17 || got[2] != 19 {
		t.Errorf("after=16: expected [17 18 19], got %v", got)
	}

	page, err = env.store.GetMessagesByTags(channelID, tuple, 0, 19, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 0 {
		t.Errorf("after=19: expected empty, got %v", seqsOf(page))
	}
}

func TestEditMovesTupleAndDropRemoves(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")
	oldTuple := mustTuple(t, "msig", "greymass", "vp42")
	newTuple := mustTuple(t, "msig", "greymass", "vp43")

	env.sendPost(t, 10, "alice", "governance", "post", []string{"msig", "greymass", "vp42"})
	env.editPost(t, 11, 10, "alice", "governance", "moved", []string{"msig", "greymass", "vp43"})

	msgs, _ := env.store.GetMessagesByTags(channelID, oldTuple, 0, 0, 50, false)
	if len(msgs) != 0 {
		t.Errorf("expected old tuple to be empty after edit, got %v", seqsOf(msgs))
	}
	msgs, _ = env.store.GetMessagesByTags(channelID, newTuple, 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 10 {
		t.Errorf("expected new tuple to hold [10], got %v", got)
	}

	env.editPost(t, 12, 10, "alice", "governance", "same tuple", []string{"msig", "greymass", "vp43"})
	msgs, _ = env.store.GetMessagesByTags(channelID, newTuple, 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 10 {
		t.Errorf("expected unchanged tuple to keep [10], got %v", got)
	}

	env.editPost(t, 13, 10, "alice", "governance", "tags dropped", nil)
	msgs, _ = env.store.GetMessagesByTags(channelID, newTuple, 0, 0, 50, false)
	if len(msgs) != 0 {
		t.Errorf("expected index key removed when the edit carries no tags, got %v", seqsOf(msgs))
	}
}

func TestEditAddsTupleToUntaggedPost(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")

	env.sendPost(t, 10, "alice", "governance", "untagged", nil)
	env.editPost(t, 11, 10, "alice", "governance", "now tagged", []string{"msig", "greymass", "vp42"})

	msgs, _ := env.store.GetMessagesByTags(channelID, mustTuple(t, "msig", "greymass", "vp42"), 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 10 {
		t.Errorf("expected [10], got %v", got)
	}
}

func TestReplyInheritsTuple(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")
	tuple := mustTuple(t, "msig", "greymass", "vp42")

	env.sendPost(t, 10, "alice", "governance", "root", []string{"msig", "greymass", "vp42"})
	env.replyPost(t, 20, 10, "bob", "governance", "reply to root")
	env.replyPost(t, 30, 20, "carol", "governance", "reply to reply")

	reply, _ := env.store.GetMessage(20)
	if len(reply.Tags) != 3 || reply.Tags[2] != "vp42" {
		t.Errorf("expected reply to inherit tags, got %v", reply.Tags)
	}

	msgs, _ := env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 3 || got[0] != 10 || got[1] != 20 || got[2] != 30 {
		t.Errorf("expected [10 20 30], got %v", got)
	}

	env.editPost(t, 40, 20, "bob", "governance", "edited reply", nil)
	msgs, _ = env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 3 {
		t.Errorf("expected an edited reply to stay under its tuple, got %v", got)
	}
}

func TestDeletedExcludedUnlessRequested(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")
	tuple := mustTuple(t, "msig", "greymass", "vp42")

	env.sendPost(t, 10, "alice", "governance", "keep", []string{"msig", "greymass", "vp42"})
	env.sendPost(t, 11, "bob", "governance", "remove", []string{"msig", "greymass", "vp42"})
	env.delPost(t, 12, 11, "unicove.msg", "governance")

	msgs, _ := env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 10 {
		t.Errorf("expected [10], got %v", got)
	}
	msgs, _ = env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, true)
	if got := seqsOf(msgs); len(got) != 2 {
		t.Errorf("expected [10 11] with include_deleted, got %v", got)
	}
}

func TestTagSummary(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")
	tuple := mustTuple(t, "msig", "greymass", "vp42")

	empty, err := env.store.GetTagSummary(channelID, tuple)
	if err != nil {
		t.Fatal(err)
	}
	if empty.Count != 0 || empty.LastMessage != nil || empty.LastActivity != "" {
		t.Errorf("expected empty summary, got %+v", empty)
	}
	if len(empty.Tags) != 3 || empty.Tags[0] != "msig" {
		t.Errorf("expected tags echoed back, got %v", empty.Tags)
	}

	env.sendPost(t, 10, "alice", "governance", "first words here", []string{"msig", "greymass", "vp42"})
	env.sendPost(t, 11, "bob", "governance", "middle", []string{"msig", "greymass", "vp42"})
	env.sendPost(t, 12, "carol", "governance", "last but deleted", []string{"msig", "greymass", "vp42"})
	env.delPost(t, 13, 12, "carol", "governance")

	summary, err := env.store.GetTagSummary(channelID, tuple)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Count != 2 {
		t.Errorf("expected count 2, got %d", summary.Count)
	}
	if summary.LastMessage == nil || summary.LastMessage.Seq != 11 || summary.LastMessage.Sender != "bob" {
		t.Errorf("expected preview of seq 11 by bob, got %+v", summary.LastMessage)
	}
	if summary.LastMessage.Body != "middle" {
		t.Errorf("expected preview body 'middle', got %q", summary.LastMessage.Body)
	}
	if summary.LastActivity == "" {
		t.Error("expected last_activity to be set")
	}
}

func TestRetentionDropsTagIndex(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")
	tuple := mustTuple(t, "msig", "greymass", "vp42")

	env.sendPost(t, 10, "alice", "governance", "old", []string{"msig", "greymass", "vp42"})
	env.sendPost(t, 20, "bob", "governance", "new", []string{"msig", "greymass", "vp42"})

	if _, err := env.store.DeleteMessagesBeforeSeq(15); err != nil {
		t.Fatal(err)
	}

	iter, err := env.store.db.NewIter(&pebble.IterOptions{
		LowerBound: encodeTagIdxPrefix(channelID, tuple),
		UpperBound: encodeTagIdxKey(channelID, tuple, ^uint64(0)),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	var keys int
	for iter.First(); iter.Valid(); iter.Next() {
		keys++
	}
	if keys != 1 {
		t.Errorf("expected one index key to survive retention, got %d", keys)
	}
	msgs, _ := env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 20 {
		t.Errorf("expected [20], got %v", got)
	}
}

func TestBackfillTagIndex(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := chain.StringToName("governance")
	tuple := mustTuple(t, "msig", "greymass", "vp42")

	env.writeMessage(t, &Message{
		Seq: 10, Sender: "alice", Channel: "governance", ChannelID: channelID,
		Content: "x", Title: "t", Body: "root", Tags: []string{"msig", "greymass", "vp42"},
	})
	env.writeMessage(t, &Message{
		Seq: 20, Sender: "bob", Channel: "governance", ChannelID: channelID,
		Content: "x", Body: "reply", ReplyTo: 10, ThreadRoot: 10,
	})
	env.writeMessage(t, &Message{
		Seq: 30, Sender: "carol", Channel: "governance", ChannelID: channelID,
		Content: "x", Body: "untagged",
	})

	msgs, _ := env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, false)
	if len(msgs) != 0 {
		t.Fatalf("expected no index before backfill, got %v", seqsOf(msgs))
	}

	if err := env.store.BackfillTagIndex(); err != nil {
		t.Fatal(err)
	}
	version, _ := env.store.GetTagIndexVersion()
	if version != TagIndexVersion {
		t.Errorf("expected version %d, got %d", TagIndexVersion, version)
	}

	msgs, _ = env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 2 || got[0] != 10 || got[1] != 20 {
		t.Errorf("expected [10 20] after backfill, got %v", got)
	}
	reply, _ := env.store.GetMessage(20)
	if len(reply.Tags) != 3 {
		t.Errorf("expected backfill to inherit tags onto the reply, got %v", reply.Tags)
	}

	if err := env.store.BackfillTagIndex(); err != nil {
		t.Fatal(err)
	}
	msgs, _ = env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, false)
	if len(msgs) != 2 {
		t.Errorf("expected a second backfill to be a no-op, got %v", seqsOf(msgs))
	}
}

func TestTruncatePreviewRuneAware(t *testing.T) {
	short := "hello world"
	if got := truncatePreview(short); got != short {
		t.Errorf("expected short string unchanged, got %q", got)
	}

	words := strings.Repeat("word ", 40)
	got := truncatePreview(words)
	if !strings.HasSuffix(got, "…") || len(got) > MaxPreviewLength+len("…") {
		t.Errorf("expected word-boundary cut with ellipsis, got %q (%d bytes)", got, len(got))
	}
	if strings.HasSuffix(strings.TrimSuffix(got, "…"), " ") {
		t.Errorf("expected cut before the space, got %q", got)
	}

	cjk := strings.Repeat("你", 100)
	got = truncatePreview(cjk)
	body := strings.TrimSuffix(got, "…")
	if len(body)%3 != 0 || len(body) > MaxPreviewLength {
		t.Errorf("expected cut on a rune boundary, got %d bytes", len(body))
	}
	for _, r := range body {
		if r != '你' {
			t.Fatalf("expected intact runes, got %q", r)
		}
	}

	straddle := strings.Repeat("a", MaxPreviewLength-1) + "你" + strings.Repeat("b", 20)
	got = truncatePreview(straddle)
	body = strings.TrimSuffix(got, "…")
	if len(body) != MaxPreviewLength-1 {
		t.Errorf("expected the straddling rune to be dropped, got %d bytes", len(body))
	}
}

func newTestHandler(env *testEnv) http.Handler {
	acceptHTTP.Store(true)
	cfg := &Config{MaxSubsPerConn: 50}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleRPC(cfg, env.store, env.channels, env.members, env.broadcaster, w, r)
	})
}

func doJSON(t *testing.T, h http.Handler, method, target, body string) (int, map[string]any) {
	t.Helper()
	var req *http.Request
	if body != "" {
		req = httptest.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(method, target, nil)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("invalid JSON (%d): %s", rec.Code, rec.Body.String())
	}
	return rec.Code, out
}

func TestGetMessagesTagsEndpoint(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	forumChannel(env, "governance", "unicove.msg")
	h := newTestHandler(env)

	env.sendPost(t, 10, "alice", "governance", "first", []string{"msig", "greymass", "vp42"})
	env.sendPost(t, 11, "bob", "governance", "elsewhere", []string{"topic", "sentiment", "vp42"})
	env.sendPost(t, 12, "carol", "governance", "second", []string{"msig", "greymass", "vp42"})

	code, out := doJSON(t, h, http.MethodGet, "/v1/msg/get_messages?channel=governance&tags=msig,greymass,vp42", "")
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %v", code, out)
	}
	messages := out["messages"].([]any)
	if len(messages) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(messages))
	}
	first := messages[0].(map[string]any)
	if first["seq"].(float64) != 10 || first["content"] == "" {
		t.Errorf("expected seq 10 with content, got %v", first)
	}
	if out["has_more"] != false {
		t.Errorf("expected has_more false, got %v", out["has_more"])
	}

	code, out = doJSON(t, h, http.MethodPost, "/v1/msg/get_messages",
		`{"channel":"governance","tags":["msig","greymass","vp42"],"limit":1,"omit_content":true}`)
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %v", code, out)
	}
	messages = out["messages"].([]any)
	if len(messages) != 1 || out["has_more"] != true {
		t.Fatalf("expected one message with has_more, got %v", out)
	}
	only := messages[0].(map[string]any)
	if only["seq"].(float64) != 12 || only["content"] != "" || only["body"] != "second" {
		t.Errorf("expected seq 12 with empty content and body, got %v", only)
	}

	code, out = doJSON(t, h, http.MethodGet, "/v1/msg/get_messages?channel=governance&tags=a,b,c,d", "")
	if code != http.StatusBadRequest {
		t.Errorf("expected 400 for four tags, got %d: %v", code, out)
	}
}

func TestGetTagSummaryEndpoint(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	forumChannel(env, "governance", "unicove.msg")
	h := newTestHandler(env)

	env.sendPost(t, 10, "alice", "governance", "first", []string{"msig", "greymass", "vp42"})
	env.sendPost(t, 11, "bob", "governance", "topic post", []string{"topic", "sentiment", "vp42"})
	env.sendPost(t, 12, "carol", "governance", "second", []string{"msig", "greymass", "vp42"})

	code, out := doJSON(t, h, http.MethodGet,
		"/v1/msg/get_tag_summary?channel=governance&tags=msig,greymass,vp42&tags=topic,sentiment,vp42&tags=msig,nobody,vp1", "")
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %v", code, out)
	}
	summaries := out["summaries"].([]any)
	if len(summaries) != 3 {
		t.Fatalf("expected 3 summaries, got %d", len(summaries))
	}
	msig := summaries[0].(map[string]any)
	if msig["count"].(float64) != 2 {
		t.Errorf("expected count 2, got %v", msig["count"])
	}
	if msig["last_message"].(map[string]any)["sender"] != "carol" {
		t.Errorf("expected carol as last poster, got %v", msig["last_message"])
	}
	topic := summaries[1].(map[string]any)
	if topic["count"].(float64) != 1 {
		t.Errorf("expected count 1, got %v", topic["count"])
	}
	none := summaries[2].(map[string]any)
	if none["count"].(float64) != 0 || none["last_message"] != nil {
		t.Errorf("expected empty summary, got %v", none)
	}

	code, out = doJSON(t, h, http.MethodPost, "/v1/msg/get_tag_summary",
		`{"channel":"governance","tuples":[["msig","greymass","vp42"]]}`)
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %v", code, out)
	}
	if len(out["summaries"].([]any)) != 1 {
		t.Errorf("expected one summary, got %v", out)
	}

	code, _ = doJSON(t, h, http.MethodGet, "/v1/msg/get_tag_summary?channel=governance", "")
	if code != http.StatusBadRequest {
		t.Errorf("expected 400 without tags, got %d", code)
	}
	code, _ = doJSON(t, h, http.MethodGet, "/v1/msg/get_tag_summary?tags=a,b,c", "")
	if code != http.StatusBadRequest {
		t.Errorf("expected 400 without channel, got %d", code)
	}
}

func TestIsForumFormat(t *testing.T) {
	for _, f := range []string{"forum", "forum.msg", "forum.gm"} {
		if !isForumFormat(f) {
			t.Errorf("expected %q to be a forum format", f)
		}
	}
	for _, f := range []string{"", "chat.msg", "forumx", "blog.msg"} {
		if isForumFormat(f) {
			t.Errorf("expected %q not to be a forum format", f)
		}
	}
}

func TestDeployedFormatNameDecodesAndIndexes(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := chain.StringToName("governance")
	env.channels.SetOwner(channelID, "governance", "unicove.msg")
	env.channels.SetFormat(channelID, "forum.msg")

	env.sendPost(t, 10, "alice", "governance", "position paper", []string{"msig", "greymass", "vp42"})

	msg, _ := env.store.GetMessage(10)
	if msg.Body != "position paper" || len(msg.Tags) != 3 {
		t.Fatalf("expected decoded forum fields under format forum.msg, got body=%q tags=%v", msg.Body, msg.Tags)
	}
	msgs, _ := env.store.GetMessagesByTags(channelID, mustTuple(t, "msig", "greymass", "vp42"), 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 10 {
		t.Errorf("expected [10], got %v", got)
	}
}

func TestBackfillDecodesUndecodedForumMessages(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := chain.StringToName("forum")
	tuple := mustTuple(t, "msig", "greymass", "vp42")

	batch := env.store.NewBatch()
	if err := env.store.WriteChannel(batch, &ChannelInfo{ID: channelID, Name: "forum", Owner: "wharfkittest", Format: "forum.gm"}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	content := base64.StdEncoding.EncodeToString(packPostContent("Title", "stored before the fix", []string{"msig", "greymass", "vp42"}))
	env.writeMessage(t, &Message{Seq: 10, Sender: "alice", Channel: "forum", ChannelID: channelID, Content: content})
	env.writeMessage(t, &Message{Seq: 11, Sender: "wharfkittest", Channel: "forum", ChannelID: channelID, Content: "set format to forum.gm", Type: "system"})
	env.writeMessage(t, &Message{Seq: 12, Sender: "bob", Channel: "forum", ChannelID: channelID, Content: "not base64 at all!"})

	if err := env.store.BackfillTagIndex(); err != nil {
		t.Fatal(err)
	}

	msg, _ := env.store.GetMessage(10)
	if msg.Body != "stored before the fix" || len(msg.Tags) != 3 {
		t.Errorf("expected backfill to decode the stored post, got body=%q tags=%v", msg.Body, msg.Tags)
	}
	msgs, _ := env.store.GetMessagesByTags(channelID, tuple, 0, 0, 50, false)
	if got := seqsOf(msgs); len(got) != 1 || got[0] != 10 {
		t.Errorf("expected [10], got %v", got)
	}
	sys, _ := env.store.GetMessage(11)
	if sys.Body != "" || sys.Title != "" {
		t.Errorf("expected system message untouched, got %+v", sys)
	}
	plain, _ := env.store.GetMessage(12)
	if plain.Body != "" || plain.Content != "not base64 at all!" {
		t.Errorf("expected undecodable message untouched, got %+v", plain)
	}
}

func TestDelClearsForumText(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()
	channelID := forumChannel(env, "governance", "unicove.msg")

	env.sendPost(t, 10, "alice", "governance", "secret words", []string{"msig"})
	env.replyPost(t, 11, 10, "bob", "governance", "a reply")
	env.delPost(t, 12, 10, "alice", "governance")

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if !msg.Deleted || msg.Title != "" || msg.Body != "" {
		t.Errorf("expected deleted post without title or body, got title=%q body=%q", msg.Title, msg.Body)
	}

	msgs, err := env.store.GetMessagesByChannel(channelID, 0, 0, 50, true)
	if err != nil {
		t.Fatal(err)
	}
	env.store.ResolveReplyPreviews(msgs)
	for _, m := range msgs {
		if m.Seq == 11 && (m.ReplyToPreview == nil || m.ReplyToPreview.Body != "") {
			t.Errorf("expected reply preview without the deleted body, got %+v", m.ReplyToPreview)
		}
	}
}
