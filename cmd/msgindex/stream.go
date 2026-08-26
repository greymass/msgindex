package main

import (
	crypto_rand "crypto/rand"
	"encoding/hex"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/greymass/roborovski/libraries/chain"
	"github.com/greymass/roborovski/libraries/logger"
)

const MaxStreamReadBytes = 4096

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 4096,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type WSMessage struct {
	Type           string `json:"type"`
	SubID          string `json:"sub_id,omitempty"`
	Channel        string `json:"channel,omitempty"`
	Backfill       int    `json:"backfill,omitempty"`
	IncludeDeleted bool   `json:"include_deleted,omitempty"`
}

type WSResponse struct {
	Type     string    `json:"type"`
	SubID    string    `json:"sub_id,omitempty"`
	Messages []Message `json:"messages,omitempty"`
	Message  *Message  `json:"message,omitempty"`
	Complete bool      `json:"complete,omitempty"`
	LastSeq  uint64    `json:"last_seq,omitempty"`
	Error    string    `json:"error,omitempty"`
}

func handleStream(cfg *Config, channels *ChannelCache, bc *Broadcaster, w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		logger.Printf("http", "WebSocket upgrade failed: %v", err)
		return
	}
	conn.SetReadLimit(MaxStreamReadBytes)
	remoteAddr := conn.RemoteAddr().String()
	connectedAt := time.Now()
	subs := make(map[string]bool)
	logger.Printf("http", "WebSocket connected: %s", remoteAddr)
	defer func() {
		logger.Printf("http", "WebSocket disconnected: %s duration=%s subs=%d", remoteAddr, time.Since(connectedAt).Round(time.Second), len(subs))
	}()
	defer conn.Close()

	sendChan := make(chan any, 100)
	done := make(chan struct{})
	defer bc.UnsubscribeAll(sendChan)
	defer close(done)

	var writeMu sync.Mutex

	go func() {
		for {
			select {
			case <-done:
				return
			case msg := <-sendChan:
				writeMu.Lock()
				conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
				if err := conn.WriteJSON(msg); err != nil {
					writeMu.Unlock()
					return
				}
				writeMu.Unlock()
			}
		}
	}()

	pingTicker := time.NewTicker(30 * time.Second)
	defer pingTicker.Stop()

	go func() {
		for range pingTicker.C {
			writeMu.Lock()
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				writeMu.Unlock()
				return
			}
			writeMu.Unlock()
		}
	}()

	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	heartbeatTicker := time.NewTicker(30 * time.Second)
	defer heartbeatTicker.Stop()

	go func() {
		for {
			select {
			case <-done:
				return
			case <-heartbeatTicker.C:
				msg := map[string]any{
					"type":      "heartbeat",
					"last_seq":  bc.GetCurrentSeq(),
					"timestamp": time.Now().UTC().Format(time.RFC3339),
				}
				select {
				case sendChan <- msg:
				case <-done:
					return
				default:
				}
			}
		}
	}()


	for {
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))

		var msg WSMessage
		if err := conn.ReadJSON(&msg); err != nil {
			if websocket.IsCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				logger.Printf("http", "WebSocket closed normally: %s", remoteAddr)
			} else if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				logger.Printf("http", "WebSocket unexpected close: %s err=%v", remoteAddr, err)
			} else {
				logger.Printf("http", "WebSocket read error: %s err=%v", remoteAddr, err)
			}
			return
		}

		switch msg.Type {
		case "subscribe":
			if len(subs) >= cfg.MaxSubsPerConn {
				sendChan <- WSResponse{
					Type:  "error",
					Error: "max subscriptions reached",
				}
				continue
			}

			if msg.Channel == "" {
				sendChan <- WSResponse{
					Type:  "error",
					Error: "channel is required",
				}
				continue
			}

			channelID := chain.StringToName(msg.Channel)

			subID := msg.SubID
			if subID == "" {
				subID = generateSubID()
			}

			bc.Subscribe(subID, channelID, sendChan, msg.IncludeDeleted)
			subs[subID] = true

			sendChan <- WSResponse{
				Type:  "subscribed",
				SubID: subID,
			}

		case "unsubscribe":
			if msg.SubID != "" && subs[msg.SubID] {
				bc.Unsubscribe(msg.SubID)
				delete(subs, msg.SubID)
			}

		case "ping":
			sendChan <- WSResponse{Type: "pong"}

		default:
			sendChan <- WSResponse{
				Type:  "error",
				Error: "unknown message type",
			}
		}
	}
}

func generateSubID() string {
	var buf [12]byte
	crypto_rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

