package main

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"
	"unicode/utf8"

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
	PrefixTagIdx     byte = 0x80
)

const TagTupleLen = 3

const TagIndexVersion uint64 = 2

// TagTuple holds the first three forum tags as names; unused positions are zero.
type TagTuple [TagTupleLen]uint64

func tagTupleOf(tags []string) (TagTuple, bool) {
	var tuple TagTuple
	if len(tags) == 0 {
		return tuple, false
	}
	for i := 0; i < TagTupleLen && i < len(tags); i++ {
		tuple[i] = chain.StringToName(tags[i])
	}
	return tuple, true
}

func (t TagTuple) Strings() []string {
	out := make([]string, 0, TagTupleLen)
	for _, v := range t {
		if v == 0 {
			break
		}
		out = append(out, chain.NameToString(v))
	}
	return out
}

func encodeTagIdxPrefix(channelID uint64, tuple TagTuple) []byte {
	key := make([]byte, 33)
	key[0] = PrefixTagIdx
	binary.BigEndian.PutUint64(key[1:9], channelID)
	for i, v := range tuple {
		binary.BigEndian.PutUint64(key[9+i*8:17+i*8], v)
	}
	return key
}

func encodeTagIdxKey(channelID uint64, tuple TagTuple, seq uint64) []byte {
	key := make([]byte, 41)
	copy(key, encodeTagIdxPrefix(channelID, tuple))
	binary.BigEndian.PutUint64(key[33:41], seq)
	return key
}

type Message struct {
	Seq            uint64          `json:"seq"`
	BlockNum       uint32          `json:"block_num"`
	TrxID          string          `json:"trx_id,omitempty"`
	Timestamp      string          `json:"timestamp"`
	Sender         string          `json:"sender"`
	Channel        string          `json:"channel"`
	ChannelID      uint64          `json:"channel_id"`
	Content        string          `json:"content"`
	Type           string          `json:"type,omitempty"`
	EditedAt       string          `json:"edited_at,omitempty"`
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

func truncatePreview(s string) string {
	if len(s) <= MaxPreviewLength {
		return s
	}
	cut := MaxPreviewLength
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	if i := strings.LastIndex(s[:cut], " "); i > MaxPreviewLength/2 {
		cut = i
	}
	return s[:cut] + "…"
}

func NewMessagePreview(msg *Message) *MessagePreview {
	preview := &MessagePreview{
		Seq:     msg.Seq,
		Sender:  msg.Sender,
		Content: truncatePreview(msg.Content),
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
		preview.Body = truncatePreview(body)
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

// The format is the contract account: forum.msg on Vaulta, forum.gm on Jungle 4.
func isForumFormat(format string) bool {
	return format == "forum" || strings.HasPrefix(format, "forum.")
}

func decodeForumMessage(msg *Message) bool {
	decoded, err := base64.StdEncoding.DecodeString(msg.Content)
	if err != nil {
		return false
	}
	title, body, tags, err := decodePostContent(decoded)
	if err != nil {
		return false
	}
	msg.Title = title
	msg.Body = body
	msg.Tags = nil
	if len(tags) > 0 {
		msg.Tags = tags
	}
	return true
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
