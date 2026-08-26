package main

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/greymass/roborovski/libraries/chain"
)

const (
	PrefixMeta       byte = 0x00
	PrefixMessage    byte = 0x10
	PrefixChannelIdx byte = 0x20
	PrefixChannel    byte = 0x30
	PrefixMember     byte = 0x40
	PrefixReaction   byte = 0x50
	PrefixThreadIdx  byte = 0x60
	PrefixThreadMeta byte = 0x70
)

type Message struct {
	Seq       uint64   `json:"seq"`
	BlockNum  uint32   `json:"block_num"`
	Timestamp string   `json:"timestamp"`
	Sender    string   `json:"sender"`
	Channel   string   `json:"channel"`
	ChannelID uint64   `json:"channel_id"`
	Content   string   `json:"content"`
	Type      string   `json:"type,omitempty"`
	EditedAt  string   `json:"edited_at,omitempty"`
	Deleted        bool            `json:"deleted,omitempty"`
	Mutations      []uint64        `json:"mutations,omitempty"`
	ReplyTo        uint64          `json:"reply_to,omitempty"`
	ReplyToPreview *MessagePreview `json:"reply_to_preview,omitempty"`
	ThreadRoot     uint64          `json:"thread_root,omitempty"`
	Reactions      []Reaction      `json:"reactions,omitempty"`

	Title string   `json:"title,omitempty"`
	Body  string   `json:"body,omitempty"`
	Tags  []string `json:"tags,omitempty"`

	ThreadReplyCount       int    `json:"thread_reply_count,omitempty"`
	ThreadLastReplyAt      string `json:"thread_last_reply_at,omitempty"`
	ThreadParticipantCount int    `json:"thread_participant_count,omitempty"`
}

type Reaction struct {
	Emoji   string   `json:"emoji"`
	Senders []string `json:"senders"`
}

func encodeMessageKey(seq uint64) []byte {
	key := make([]byte, 9)
	key[0] = PrefixMessage
	binary.BigEndian.PutUint64(key[1:], seq)
	return key
}

func encodeChannelKey(channelID uint64) []byte {
	key := make([]byte, 9)
	key[0] = PrefixChannel
	binary.BigEndian.PutUint64(key[1:], channelID)
	return key
}

func encodeChannelIdxKey(channel uint64, seq uint64) []byte {
	key := make([]byte, 17)
	key[0] = PrefixChannelIdx
	binary.BigEndian.PutUint64(key[1:9], channel)
	binary.BigEndian.PutUint64(key[9:17], seq)
	return key
}

type MessagePreview struct {
	Seq     uint64 `json:"seq"`
	Sender  string `json:"sender"`
	Content string `json:"content"`
	Body    string `json:"body,omitempty"`
	Deleted bool   `json:"deleted,omitempty"`
}

const MaxPreviewLength = 150

func NewMessagePreview(msg *Message) *MessagePreview {
	content := msg.Content
	if len(content) > MaxPreviewLength {
		if i := strings.LastIndex(content[:MaxPreviewLength], " "); i > MaxPreviewLength/2 {
			content = content[:i] + "…"
		} else {
			content = content[:MaxPreviewLength] + "…"
		}
	}
	preview := &MessagePreview{
		Seq:     msg.Seq,
		Sender:  msg.Sender,
		Content: content,
		Deleted: msg.Deleted,
	}
	body := msg.Body
	if body == "" {
		if decoded, err := base64.StdEncoding.DecodeString(msg.Content); err == nil {
			if _, b, _, err := decodePostContent(decoded); err == nil && b != "" {
				body = b
			}
		}
	}
	if body != "" {
		if len(body) > MaxPreviewLength {
			if i := strings.LastIndex(body[:MaxPreviewLength], " "); i > MaxPreviewLength/2 {
				body = body[:i] + "…"
			} else {
				body = body[:MaxPreviewLength] + "…"
			}
		}
		preview.Body = body
	}
	return preview
}

type ResourceStats struct {
	AvgCpuUs    float64 `json:"avg_cpu_us"`
	AvgNetWords float64 `json:"avg_net_words"`
	SampleCount uint64  `json:"sample_count"`
}

type MemberInfo struct {
	Account      string `json:"account"`
	AccountID    uint64 `json:"account_id"`
	ChannelID    uint64 `json:"channel_id"`
	MessageCount uint64 `json:"message_count"`
	LastActiveAt string `json:"last_active_at"`
}

func encodeReactionKey(seq uint64) []byte {
	key := make([]byte, 9)
	key[0] = PrefixReaction
	binary.BigEndian.PutUint64(key[1:], seq)
	return key
}

func encodeMemberKey(channelID, accountID uint64) []byte {
	key := make([]byte, 17)
	key[0] = PrefixMember
	binary.BigEndian.PutUint64(key[1:9], channelID)
	binary.BigEndian.PutUint64(key[9:17], accountID)
	return key
}

type ThreadMeta struct {
	ReplyCount   int      `json:"reply_count"`
	LastReplyAt  string   `json:"last_reply_at"`
	Participants []string `json:"participants"`
}

func encodeThreadIdxKey(channelID, replyToSeq, replySeq uint64) []byte {
	key := make([]byte, 25)
	key[0] = PrefixThreadIdx
	binary.BigEndian.PutUint64(key[1:9], channelID)
	binary.BigEndian.PutUint64(key[9:17], replyToSeq)
	binary.BigEndian.PutUint64(key[17:25], replySeq)
	return key
}

func encodeThreadMetaKey(seq uint64) []byte {
	key := make([]byte, 9)
	key[0] = PrefixThreadMeta
	binary.BigEndian.PutUint64(key[1:], seq)
	return key
}

func decodePostContent(data []byte) (title, body string, tags []string, err error) {
	offset := 0

	titleLen, n := binary.Uvarint(data[offset:])
	if n <= 0 {
		return "", "", nil, fmt.Errorf("invalid title length varint")
	}
	offset += n
	if offset+int(titleLen) > len(data) {
		return "", "", nil, fmt.Errorf("title length exceeds data")
	}
	title = string(data[offset : offset+int(titleLen)])
	offset += int(titleLen)

	if offset >= len(data) {
		return "", "", nil, fmt.Errorf("unexpected end after title")
	}
	bodyLen, n := binary.Uvarint(data[offset:])
	if n <= 0 {
		return "", "", nil, fmt.Errorf("invalid body length varint")
	}
	offset += n
	if offset+int(bodyLen) > len(data) {
		return "", "", nil, fmt.Errorf("body length exceeds data")
	}
	body = string(data[offset : offset+int(bodyLen)])
	offset += int(bodyLen)

	if offset >= len(data) {
		return title, body, nil, nil
	}
	tagCount, n := binary.Uvarint(data[offset:])
	if n <= 0 {
		return title, body, nil, nil
	}
	offset += n
	if offset+int(tagCount)*8 > len(data) {
		return "", "", nil, fmt.Errorf("tags exceed data")
	}
	tags = make([]string, tagCount)
	for i := uint64(0); i < tagCount; i++ {
		nameVal := binary.LittleEndian.Uint64(data[offset : offset+8])
		tags[i] = chain.NameToString(nameVal)
		offset += 8
	}

	return title, body, tags, nil
}
