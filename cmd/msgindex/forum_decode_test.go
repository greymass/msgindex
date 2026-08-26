package main

import (
	"encoding/base64"
	"encoding/binary"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/greymass/roborovski/libraries/chain"
)

func packVaruint32(n int) []byte {
	var buf []byte
	for n > 0x7F {
		buf = append(buf, byte(n&0x7F)|0x80)
		n >>= 7
	}
	buf = append(buf, byte(n&0x7F))
	return buf
}

func packString(s string) []byte {
	b := []byte(s)
	return append(packVaruint32(len(b)), b...)
}

func packName(name string) []byte {
	val := chain.StringToName(name)
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf, val)
	return buf
}

func packPostContent(title, body string, tags []string) []byte {
	var result []byte
	result = append(result, packString(title)...)
	result = append(result, packString(body)...)
	result = append(result, packVaruint32(len(tags))...)
	for _, tag := range tags {
		result = append(result, packName(tag)...)
	}
	return result
}

func TestDecodePostContentBasic(t *testing.T) {
	data := packPostContent("Hello World", "This is the body", []string{"general"})
	title, body, tags, err := decodePostContent(data)
	if err != nil {
		t.Fatal(err)
	}
	if title != "Hello World" {
		t.Errorf("expected title 'Hello World', got %q", title)
	}
	if body != "This is the body" {
		t.Errorf("expected body 'This is the body', got %q", body)
	}
	if len(tags) != 1 || tags[0] != "general" {
		t.Errorf("expected tags=[general], got %v", tags)
	}
}

func TestDecodePostContentEmptyBody(t *testing.T) {
	data := packPostContent("Title Only", "", []string{})
	title, body, tags, err := decodePostContent(data)
	if err != nil {
		t.Fatal(err)
	}
	if title != "Title Only" {
		t.Errorf("expected title 'Title Only', got %q", title)
	}
	if body != "" {
		t.Errorf("expected empty body, got %q", body)
	}
	if len(tags) != 0 {
		t.Errorf("expected 0 tags, got %d", len(tags))
	}
}

func TestDecodePostContentUnicode(t *testing.T) {
	data := packPostContent("Hello 🎉", "Body text 你好", []string{"news"})
	title, body, tags, err := decodePostContent(data)
	if err != nil {
		t.Fatal(err)
	}
	if title != "Hello 🎉" {
		t.Errorf("expected unicode title, got %q", title)
	}
	if body != "Body text 你好" {
		t.Errorf("expected unicode body, got %q", body)
	}
	if len(tags) != 1 || tags[0] != "news" {
		t.Errorf("expected tags=[news], got %v", tags)
	}
}

func TestDecodePostContentMultipleTags(t *testing.T) {
	data := packPostContent("Post", "Body", []string{"news", "tech", "defi"})
	title, body, tags, err := decodePostContent(data)
	if err != nil {
		t.Fatal(err)
	}
	if title != "Post" {
		t.Errorf("expected title 'Post', got %q", title)
	}
	if body != "Body" {
		t.Errorf("expected body 'Body', got %q", body)
	}
	if len(tags) != 3 {
		t.Fatalf("expected 3 tags, got %d", len(tags))
	}
	if tags[0] != "news" || tags[1] != "tech" || tags[2] != "defi" {
		t.Errorf("expected tags [news,tech,defi], got %v", tags)
	}
}

func TestDecodePostContentMaxTags(t *testing.T) {
	tagNames := []string{"tag1", "tag2", "tag3", "tag4", "tag5"}
	data := packPostContent("Title", "Body", tagNames)
	_, _, tags, err := decodePostContent(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(tags) != 5 {
		t.Fatalf("expected 5 tags, got %d", len(tags))
	}
}

func TestDecodePostContentNoTags(t *testing.T) {
	data := packPostContent("Title", "Body", nil)
	_, _, tags, err := decodePostContent(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(tags) != 0 {
		t.Errorf("expected 0 tags, got %d", len(tags))
	}
}

func TestDecodePostContentInvalidData(t *testing.T) {
	_, _, _, err := decodePostContent([]byte{})
	if err == nil {
		t.Error("expected error for empty data")
	}

	_, _, _, err = decodePostContent([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF})
	if err == nil {
		t.Error("expected error for impossibly large varint")
	}
}

func TestDecodePostContentTruncatedTitle(t *testing.T) {
	data := []byte{5, 'H', 'e'}
	_, _, _, err := decodePostContent(data)
	if err == nil {
		t.Error("expected error for truncated title")
	}
}

func TestDecodePostContentTruncatedTags(t *testing.T) {
	data := packPostContent("Title", "Body", nil)
	data[len(data)-1] = 2
	data = append(data, 0, 0, 0, 0, 0, 0, 0, 0)
	_, _, _, err := decodePostContent(data)
	if err == nil {
		t.Error("expected error for truncated tags")
	}
}

func TestDecodePostContentNameRoundtrip(t *testing.T) {
	names := []string{"general", "news", "a", "zzzzzzzzzzzzj"}
	for _, name := range names {
		val := chain.StringToName(name)
		result := chain.NameToString(val)
		if result != name {
			t.Errorf("name roundtrip failed: %q -> %d -> %q", name, val, result)
		}
	}
}

func TestSyncerDecodesForumSend(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")
	env.channels.SetFormat(channelID, "forum")

	postContent := packPostContent("My First Post", "Hello everyone!", nil)

	action := makeAction(10, "send", sendActionData{
		Sender:  "alice",
		Channel: "general",
		Content: base64.StdEncoding.EncodeToString(postContent),
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSend(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Title != "My First Post" {
		t.Errorf("expected title 'My First Post', got %q", msg.Title)
	}
	if msg.Body != "Hello everyone!" {
		t.Errorf("expected body 'Hello everyone!', got %q", msg.Body)
	}
}

func TestSyncerDecodesForumReply(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")
	env.channels.SetFormat(channelID, "forum")

	rootContent := packPostContent("Thread Root", "Root body", nil)
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   base64.StdEncoding.EncodeToString(rootContent),
		Title:     "Thread Root",
		Body:      "Root body",
	})

	replyContent := packPostContent("Re: Thread Root", "My reply", []string{"discussion"})
	action := makeAction(20, "reply", replyActionData{
		Sender:  "bob",
		Channel: "general",
		Seq:     10,
		Content: base64.StdEncoding.EncodeToString(replyContent),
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
	if msg.Title != "Re: Thread Root" {
		t.Errorf("expected title 'Re: Thread Root', got %q", msg.Title)
	}
	if msg.Body != "My reply" {
		t.Errorf("expected body 'My reply', got %q", msg.Body)
	}
}

func TestSyncerSkipsDecodeForNonForum(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	action := makeAction(10, "send", sendActionData{
		Sender:  "alice",
		Channel: "general",
		Content: "plain text message",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSend(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Title != "" {
		t.Errorf("expected empty title for non-forum, got %q", msg.Title)
	}
	if msg.Body != "" {
		t.Errorf("expected empty body for non-forum, got %q", msg.Body)
	}
	if msg.Content != "plain text message" {
		t.Errorf("expected content preserved, got %q", msg.Content)
	}
}

func TestProcessEditRedecodesForumContent(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")
	env.channels.SetFormat(channelID, "forum")

	origContent := packPostContent("Original Title", "Original body", []string{"news"})
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   base64.StdEncoding.EncodeToString(origContent),
		Title:     "Original Title",
		Body:      "Original body",
		Tags:      []string{"news"},
	})

	newContent := packPostContent("Updated Title", "Updated body", []string{"tech", "defi"})
	action := makeAction(100, "edit", editActionData{
		Sender:  "alice",
		Channel: "general",
		Seq:     10,
		Content: base64.StdEncoding.EncodeToString(newContent),
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processEdit(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Title != "Updated Title" {
		t.Errorf("expected title 'Updated Title', got %q", msg.Title)
	}
	if msg.Body != "Updated body" {
		t.Errorf("expected body 'Updated body', got %q", msg.Body)
	}
	if len(msg.Tags) != 2 || msg.Tags[0] != "tech" || msg.Tags[1] != "defi" {
		t.Errorf("expected tags [tech,defi], got %v", msg.Tags)
	}
}

func TestProcessEditClearsForumFieldsOnSoftDelete(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")
	env.channels.SetFormat(channelID, "forum")

	origContent := packPostContent("My Post", "Hello world", []string{"news"})
	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   base64.StdEncoding.EncodeToString(origContent),
		Title:     "My Post",
		Body:      "Hello world",
		Tags:      []string{"news"},
	})

	deletedContent := packPostContent("", "[deleted]", nil)
	action := makeAction(100, "edit", editActionData{
		Sender:  "alice",
		Channel: "general",
		Seq:     10,
		Content: base64.StdEncoding.EncodeToString(deletedContent),
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processEdit(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Title != "" {
		t.Errorf("expected empty title after soft delete, got %q", msg.Title)
	}
	if msg.Body != "[deleted]" {
		t.Errorf("expected body '[deleted]', got %q", msg.Body)
	}
	if len(msg.Tags) != 0 {
		t.Errorf("expected no tags after soft delete, got %v", msg.Tags)
	}
}

func TestProcessEditNonForumSkipsDecode(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")

	env.writeMessage(t, &Message{
		Seq:       10,
		BlockNum:  50,
		Timestamp: "1700000000",
		Sender:    "alice",
		Channel:   "general",
		ChannelID: channelID,
		Content:   "hello",
		Title:     "stale",
		Body:      "stale",
	})

	action := makeAction(100, "edit", editActionData{
		Sender:  "alice",
		Channel: "general",
		Seq:     10,
		Content: "updated plain text",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processEdit(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Content != "updated plain text" {
		t.Errorf("expected content 'updated plain text', got %q", msg.Content)
	}
	if msg.Title != "" {
		t.Errorf("expected empty title (cleared), got %q", msg.Title)
	}
	if msg.Body != "" {
		t.Errorf("expected empty body (cleared), got %q", msg.Body)
	}
}

func TestSyncerHandlesInvalidForumContent(t *testing.T) {
	env := newTestEnv(t)
	defer env.cleanup()

	channelID := chain.StringToName("general")
	env.channels.SetOwner(channelID, "general", "alice")
	env.channels.SetFormat(channelID, "forum")

	action := makeAction(10, "send", sendActionData{
		Sender:  "alice",
		Channel: "general",
		Content: "not ABI encoded",
	})

	batch := env.store.NewBatch()
	if err := env.syncer.processSend(batch, action); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		t.Fatal(err)
	}

	msg, err := env.store.GetMessage(10)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Title != "" {
		t.Errorf("expected empty title for invalid content, got %q", msg.Title)
	}
	if msg.Content != "not ABI encoded" {
		t.Errorf("expected raw content preserved, got %q", msg.Content)
	}
}
