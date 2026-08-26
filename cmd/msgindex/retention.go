package main

import (
	"encoding/binary"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	"github.com/greymass/roborovski/libraries/logger"
)

type RetentionManager struct {
	store  *Store
	cfg    *Config
	stopCh chan struct{}
	wg     sync.WaitGroup
}

func NewRetentionManager(store *Store, cfg *Config) *RetentionManager {
	return &RetentionManager{
		store:  store,
		cfg:    cfg,
		stopCh: make(chan struct{}),
	}
}

func (rm *RetentionManager) Start() {
	rm.wg.Add(1)
	go rm.loop()
}

func (rm *RetentionManager) Stop() {
	close(rm.stopCh)
	rm.wg.Wait()
}

func (rm *RetentionManager) loop() {
	defer rm.wg.Done()

	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	rm.prune()

	for {
		select {
		case <-rm.stopCh:
			return
		case <-ticker.C:
			rm.prune()
		}
	}
}

func (rm *RetentionManager) prune() {
	if rm.cfg.RetentionHours <= 0 {
		return
	}

	cutoffSeq := rm.findCutoffSeq()
	if cutoffSeq == 0 {
		return
	}

	count, err := rm.store.DeleteMessagesBeforeSeq(cutoffSeq)
	if err != nil {
		logger.Printf("retention", "Error pruning messages: %v", err)
		return
	}

	if count > 0 {
		logger.Printf("retention", "Pruned %d messages (cutoff seq=%d)", count, cutoffSeq)
	}
}

func (rm *RetentionManager) findCutoffSeq() uint64 {
	cutoffTime := time.Now().Add(-time.Duration(rm.cfg.RetentionHours) * time.Hour)
	cutoffUnix := cutoffTime.Unix()

	startKey := []byte{PrefixMessage}
	endKey := []byte{PrefixMessage + 1}

	iter, err := rm.store.db.NewIter(nil)
	if err != nil {
		return 0
	}
	defer iter.Close()

	iter.SetBounds(startKey, endKey)

	var cutoffSeq uint64
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != 9 {
			continue
		}

		var partial struct {
			Timestamp string `json:"timestamp"`
		}
		if err := json.Unmarshal(iter.Value(), &partial); err != nil {
			continue
		}

		ts, err := strconv.ParseInt(partial.Timestamp, 10, 64)
		if err != nil || ts >= cutoffUnix {
			break
		}

		cutoffSeq = binary.BigEndian.Uint64(key[1:9])
	}

	return cutoffSeq
}
