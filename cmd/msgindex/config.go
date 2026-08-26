package main

type Config struct {
	Debug      bool     `help:"Enable debug logging (all categories)"`
	Workers    int      `default:"4" help:"Number of worker threads"`
	GOGC       int      `name:"gogc" default:"100" help:"Go garbage collection target percentage"`
	DBPath     string   `name:"db-path" default:"./msgindex.db" help:"Path to Pebble database"`
	HTTPListen string   `name:"http-listen" default:":9460" help:"HTTP API TCP address ('none' to disable)"`
	HTTPSocket string   `name:"http-socket" default:"./msgindex.sock" help:"HTTP API Unix socket ('none' to disable)"`
	PprofPort  string   `name:"pprof-port" help:"Port for pprof debugging endpoint"`
	LogFilter  []string `name:"log-filter" default:"startup,sync,http" help:"Log category filter (comma-separated)"`
	LogFile    string   `name:"log-file" help:"Log output file path (logs to both stdout and file when set)"`

	ActionStreamSource string   `name:"actionstream-source" default:"stream://localhost:9081" help:"ActionStream source (stream://host:port or stream:///path/to.sock)"`
	MsgContract        string   `name:"msg-contract" default:"msg" help:"Message contract account"`
	HookContracts      []string `name:"hook-contracts" help:"Hook contract accounts to monitor (comma-separated)"`

	RetentionHours int `name:"retention-hours" default:"0" help:"Hours to retain messages (0 = unlimited)"`

	BatchSize      int  `name:"batch-size" default:"1000" help:"Batch size for syncing"`
	BackfillLimit  int  `name:"backfill-limit" default:"50" help:"Default backfill message count for WebSocket subscriptions"`
	MaxSubsPerConn int  `name:"max-subs" default:"50" help:"Max subscriptions per WebSocket connection"`
	Live           bool `name:"live" help:"Enable real-time action logging"`
}
