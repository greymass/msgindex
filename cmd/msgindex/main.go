package main

import (
	"context"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/libraries/server"
)

var acceptHTTP atomic.Bool

var (
	productionCategories = []string{"startup", "sync", "commit", "status", "http", "pebble", "retention"}
	debugCategories      = []string{"debug-action", "debug-parse"}
	allCategories        = append(append([]string{}, productionCategories...), debugCategories...)
)

func main() {
	cfg := &Config{}
	if err := config.Load(cfg, os.Args[1:]); err != nil {
		logger.Fatal("Config error: %v", err)
	}

	logger.RegisterCategories(allCategories...)
	if cfg.Debug {
		logger.SetMinLevel(logger.LevelDebug)
		logger.SetCategoryFilter(nil)
	} else if cfg.Live {
		logger.SetMinLevel(logger.LevelDebug)
		liveCategories := append([]string{}, productionCategories...)
		liveCategories = append(liveCategories, "debug-action", "debug-parse")
		logger.SetCategoryFilter(liveCategories)
	} else {
		logger.SetCategoryFilter(cfg.LogFilter)
	}

	if cfg.LogFile != "" {
		if err := logger.SetLogFile(cfg.LogFile); err != nil {
			logger.Fatal("Failed to open log file %s: %v", cfg.LogFile, err)
		}
		defer logger.Close()
		logger.Printf("startup", "Logging to file: %s", cfg.LogFile)
	}

	if cfg.GOGC > 0 {
		debug.SetGCPercent(cfg.GOGC)
	}
	runtime.GOMAXPROCS(cfg.Workers)

	logger.Printf("startup", "msgindex starting...")
	logger.Printf("startup", "Storage:")
	logger.Printf("startup", "  db-path: %s", cfg.DBPath)
	logger.Printf("startup", "Data Source:")
	logger.Printf("startup", "  actionstream-source: %s", cfg.ActionStreamSource)
	logger.Printf("startup", "Contract:")
	logger.Printf("startup", "  msg-contract: %s", cfg.MsgContract)
	if len(cfg.HookContracts) > 0 {
		logger.Printf("startup", "  hook-contracts: %s", strings.Join(cfg.HookContracts, ", "))
	}
	logger.Printf("startup", "API:")
	if cfg.HTTPListen != "none" {
		logger.Printf("startup", "  http-listen: %s", cfg.HTTPListen)
	}
	if cfg.HTTPSocket != "none" {
		logger.Printf("startup", "  http-socket: %s", cfg.HTTPSocket)
	}

	if cfg.PprofPort != "" {
		go func() {
			addr := "localhost:" + cfg.PprofPort
			if err := http.ListenAndServe(addr, nil); err != nil {
				logger.Printf("startup", "pprof server error: %v", err)
			}
		}()
	}

	store, err := NewStore(cfg.DBPath, false)
	if err != nil {
		logger.Fatal("Failed to open database: %v", err)
	}
	defer store.Close()

	if err := store.BackfillTagIndex(); err != nil {
		logger.Fatal("Failed to build tag index: %v", err)
	}

	channels := NewChannelCache()
	channels.LoadFromStore(store)

	members := NewMemberCache()
	members.LoadFromStore(store)
	for _, cid := range members.GetChannelIDs() {
		channels.SetMemberCount(cid, uint64(members.CountByChannel(cid)))
	}

	bc := NewBroadcaster(store, members, cfg.BackfillLimit)

	acceptHTTP.Store(true)

	rpcMux := http.NewServeMux()
	rpcMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		handleRPC(cfg, store, channels, members, bc, w, r)
	})

	var tcpServer, unixServer *http.Server
	if cfg.HTTPListen != "none" {
		tcpListener := server.SocketListen(cfg.HTTPListen)
		defer tcpListener.Close()
		tcpServer = &http.Server{Handler: rpcMux}
		go tcpServer.Serve(tcpListener)
	}
	if cfg.HTTPSocket != "none" {
		unixListener := server.SocketListen(cfg.HTTPSocket)
		defer unixListener.Close()
		unixServer = &http.Server{Handler: rpcMux}
		go unixServer.Serve(unixListener)
	}

	syncer := NewSyncer(store, cfg, channels, members, bc)
	if err := syncer.Start(); err != nil {
		logger.Fatal("Failed to start syncer: %v", err)
	}

	var retention *RetentionManager
	if cfg.RetentionHours > 0 {
		retention = NewRetentionManager(store, cfg)
		retention.Start()
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	logger.Printf("startup", "Service running. Press Ctrl+C to stop.")
	<-sigChan

	logger.Printf("startup", "Shutting down...")
	acceptHTTP.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if tcpServer != nil {
		tcpServer.Shutdown(ctx)
	}
	if unixServer != nil {
		unixServer.Shutdown(ctx)
	}

	syncer.Stop()
	if retention != nil {
		retention.Stop()
	}
	logger.Printf("startup", "Shutdown complete")
}
