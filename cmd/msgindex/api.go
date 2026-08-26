package main

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"

	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/server"
)

func handleRPC(cfg *Config, store *Store, channels *ChannelCache, members *MemberCache, bc *Broadcaster, w http.ResponseWriter, r *http.Request) {
	if !acceptHTTP.Load() {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	path := r.URL.Path

	if path == "/v1/msg/stream" {
		handleStream(cfg, channels, bc, w, r)
		return
	}

	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	switch path {
	case "/v1/msg/get_messages":
		handleGetMessages(cfg, store, channels, w, r)
	case "/v1/msg/get_threads":
		handleGetThreads(cfg, store, w, r)
	case "/v1/msg/get_channels":
		handleGetChannels(cfg, channels, w, r)
	case "/v1/msg/get_members":
		handleGetMembers(cfg, members, w, r)
	case "/v1/msg/health":
		handleHealth(cfg, store, channels, bc, w, r)
	default:
		http.Error(w, "Not found", http.StatusNotFound)
	}
}

type GetMessagesRequest struct {
	Channel        string `json:"channel"`
	Limit          int    `json:"limit"`
	Before         uint64 `json:"before"`
	After          uint64 `json:"after"`
	Around         uint64 `json:"around"`
	Thread         uint64 `json:"thread"`
	IncludeDeleted bool   `json:"include_deleted"`
}

func handleGetMessages(cfg *Config, store *Store, channels *ChannelCache, w http.ResponseWriter, r *http.Request) {
	var req GetMessagesRequest

	if r.Method == http.MethodGet {
		req.Channel = r.URL.Query().Get("channel")
		if s := r.URL.Query().Get("limit"); s != "" {
			req.Limit, _ = strconv.Atoi(s)
		}
		if s := r.URL.Query().Get("before"); s != "" {
			req.Before, _ = strconv.ParseUint(s, 10, 64)
		}
		if s := r.URL.Query().Get("after"); s != "" {
			req.After, _ = strconv.ParseUint(s, 10, 64)
		}
		if s := r.URL.Query().Get("around"); s != "" {
			req.Around, _ = strconv.ParseUint(s, 10, 64)
		}
		if s := r.URL.Query().Get("thread"); s != "" {
			req.Thread, _ = strconv.ParseUint(s, 10, 64)
		}
		if r.URL.Query().Get("include_deleted") == "true" {
			req.IncludeDeleted = true
		}
	} else {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			server.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
			return
		}
	}

	if req.Channel == "" {
		server.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "channel is required"})
		return
	}

	if req.Limit <= 0 || req.Limit > 200 {
		req.Limit = 50
	}

	channelID := chain.StringToName(req.Channel)

	var messages []Message
	var err error

	if req.Thread > 0 {
		replies, rerr := store.GetThreadReplies(channelID, req.Thread, req.Before, req.After, req.Limit, req.IncludeDeleted)
		if rerr != nil {
			server.WriteJSON(w, http.StatusInternalServerError, map[string]string{"error": rerr.Error()})
			return
		}

		root, rerr := store.GetMessage(req.Thread)
		if rerr != nil {
			server.WriteJSON(w, http.StatusInternalServerError, map[string]string{"error": rerr.Error()})
			return
		}
		if root != nil && req.Before == 0 && req.After == 0 {
			messages = append([]Message{*root}, replies...)
		} else {
			messages = replies
		}
	} else if req.Around > 0 {
		half := req.Limit / 2
		before, err1 := store.GetMessagesByChannel(channelID, req.Around+1, 0, half+1, req.IncludeDeleted)
		after, err2 := store.GetMessagesByChannel(channelID, 0, req.Around, half, req.IncludeDeleted)
		if err1 != nil {
			server.WriteJSON(w, http.StatusInternalServerError, map[string]string{"error": err1.Error()})
			return
		}
		if err2 != nil {
			server.WriteJSON(w, http.StatusInternalServerError, map[string]string{"error": err2.Error()})
			return
		}
		messages = append(before, after...)
	} else {
		messages, err = store.GetMessagesByChannel(channelID, req.Before, req.After, req.Limit, req.IncludeDeleted)
		if err != nil {
			server.WriteJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
	}

	if messages == nil {
		messages = []Message{}
	}

	store.ResolveReplyPreviews(messages)
	store.ResolveReactions(messages)
	store.ResolveThreadMeta(messages)

	hasMore := len(messages) == req.Limit

	server.WriteJSON(w, http.StatusOK, map[string]any{
		"messages": messages,
		"has_more": hasMore,
	})
}

func handleGetChannels(cfg *Config, channels *ChannelCache, w http.ResponseWriter, r *http.Request) {
	all := channels.GetAll()

	server.WriteJSON(w, http.StatusOK, map[string]any{
		"channels": all,
		"count":    len(all),
	})
}

func handleGetMembers(cfg *Config, members *MemberCache, w http.ResponseWriter, r *http.Request) {
	channelName := r.URL.Query().Get("channel")
	if channelName == "" {
		server.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "channel is required"})
		return
	}

	sortBy := r.URL.Query().Get("sort")
	if sortBy == "" {
		sortBy = "recent"
	}

	limit := 50
	if s := r.URL.Query().Get("limit"); s != "" {
		if v, err := strconv.Atoi(s); err == nil && v > 0 && v <= 200 {
			limit = v
		}
	}

	offset := 0
	if s := r.URL.Query().Get("offset"); s != "" {
		if v, err := strconv.Atoi(s); err == nil && v >= 0 {
			offset = v
		}
	}

	channelID := chain.StringToName(channelName)
	total := members.CountByChannel(channelID)
	memberList := members.GetByChannel(channelID, sortBy, limit, offset)
	if memberList == nil {
		memberList = []*MemberInfo{}
	}

	server.WriteJSON(w, http.StatusOK, map[string]any{
		"members": memberList,
		"count":   len(memberList),
		"total":   total,
	})
}

func handleGetThreads(cfg *Config, store *Store, w http.ResponseWriter, r *http.Request) {
	channelName := r.URL.Query().Get("channel")
	if channelName == "" {
		server.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "channel is required"})
		return
	}

	limit := 50
	if s := r.URL.Query().Get("limit"); s != "" {
		if v, err := strconv.Atoi(s); err == nil && v > 0 && v <= 200 {
			limit = v
		}
	}

	var beforeSeq uint64
	if s := r.URL.Query().Get("before"); s != "" {
		beforeSeq, _ = strconv.ParseUint(s, 10, 64)
	}

	includeDeleted := r.URL.Query().Get("include_deleted") == "true"
	sortBy := r.URL.Query().Get("sort")
	if sortBy == "" {
		sortBy = "active"
	}

	channelID := chain.StringToName(channelName)

	threads, err := store.GetThreadsByChannel(channelID, beforeSeq, limit, includeDeleted)
	if err != nil {
		server.WriteJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	if threads == nil {
		threads = []Message{}
	}

	store.ResolveThreadMeta(threads)
	store.ResolveReactions(threads)

	if sortBy == "active" {
		sort.Slice(threads, func(i, j int) bool {
			ti := threads[i].ThreadLastReplyAt
			if ti == "" {
				ti = threads[i].Timestamp
			}
			tj := threads[j].ThreadLastReplyAt
			if tj == "" {
				tj = threads[j].Timestamp
			}
			return ti > tj
		})
	}

	hasMore := len(threads) == limit

	server.WriteJSON(w, http.StatusOK, map[string]any{
		"threads":  threads,
		"has_more": hasMore,
	})
}

func handleHealth(cfg *Config, store *Store, channels *ChannelCache, bc *Broadcaster, w http.ResponseWriter, r *http.Request) {
	lastSeq, _ := store.GetLastGlobalSeq()
	server.WriteJSON(w, http.StatusOK, map[string]any{
		"status":             "ok",
		"last_global_seq":    lastSeq,
		"channel_count":      channels.Count(),
		"subscription_count": bc.GetSubscriptionCount(),
		"connection_count":   bc.GetConnectionCount(),
	})
}
