// Package commands is Ultima's front-end-agnostic command engine
// (decision D3): every front-end (RESP today, gRPC/WS later) builds a
// Command out of (ConnState, name, args) and renders the returned
// resp.Value. All P0 commands carry Redis-exact semantics and error
// strings, validated against Redis 7.2.7 by tests/differential.
package commands

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pschlump/ultima/lib/pubsub"
	"github.com/pschlump/ultima/lib/resp"
	"github.com/pschlump/ultima/lib/scripting"
	"github.com/pschlump/ultima/lib/shard"
)

// CompatVersion is the Redis version Ultima reports for drop-in
// compatibility (HELLO version, INFO redis_version).
const CompatVersion = "7.2.7"

// ConnState is the per-connection context shared by all front-ends
// (design doc §6.1 modification #3). Front-ends create one per connection
// with Engine.NewConnState and drop it with Engine.CloseConn.
type ConnState struct {
	Proto   int // negotiated RESP version: 2 or 3
	Authed  bool
	Name    string
	DB      int
	ID      uint64
	Addr    string
	Created time.Time
	Quit    bool // set by QUIT; the front-end closes the connection

	// User is the authenticated identity on the JWT-gated surfaces (M6a,
	// §9.3): the account username from the verified access token. Empty on
	// RESP (whose requirepass AUTH stays identity-less, §10.1).
	User string

	// Multi-mode transaction state (M3, §4.2): Multi marks the connection
	// between MULTI and EXEC/DISCARD; Queue holds the queued commands
	// (deep copies of the client's args); QueueErr records a queue-time
	// error (unknown command, bad arity) that makes EXEC abort with
	// EXECABORT; Watch holds the keys sampled by WATCH for EXEC's dirty
	// check.
	Multi    bool
	Queue    [][][]byte
	QueueErr bool
	Watch    []WatchRef

	// tok is the pause token this connection's shard tasks carry while it
	// executes a transaction under EXEC (§4.2); 0 outside EXEC.
	tok uint64

	// inls implements pipelined-burst coalescing (M9b, ExecuteBurst): a
	// lazily allocated per-shard slot table. While a burst group task runs
	// on shard i's goroutine it holds inls[i], and do() for a key on shard
	// i runs fn directly instead of a DoTok round trip (which would
	// self-deadlock). Concurrent group tasks of one connection touch
	// distinct slots, so the table needs no synchronization.
	inls []*shard.Shard

	// Burst scratch (M9b): reused across ExecuteBurst's segments so the
	// fan-out doesn't allocate per burst. Single-connection use; group
	// tasks write only their own out positions.
	burstGroups map[int][]int
	burstOut    []resp.Value
	burstDones  []chan struct{}

	// inExec marks the execution phase of EXEC; blocking commands (M3
	// part 5) consult it to take their non-blocking fast path.
	inExec bool

	// Pub/sub state (M3): subs and psubs are this connection's channel
	// and pattern subscription sets; a RESP2 connection with any live
	// subscription is in subscribe mode (see the gate in Execute).
	// StartPush is the front-end hook (lib/respserver) that lazily
	// creates the per-connection push writer on first subscription and
	// returns its enqueue func, cached in deliver; nil in unit tests,
	// in which case broker deliveries to this connection are dropped.
	// outbox holds extra reply frames produced by multi-frame commands
	// (subscribe acks beyond the first, self-addressed publish pushes
	// postponed behind the command reply); the front-end drains it with
	// DrainOutbox after every Execute, after the command reply.
	subs      map[string]struct{}
	psubs     map[string]struct{}
	StartPush func() func(resp.Value)
	deliver   func(resp.Value)
	outbox    []resp.Value

	// monitorCancel deregisters this connection's MONITOR feed (M6d);
	// nil when the connection is not monitoring. CloseConn calls it.
	monitorCancel func()

	// trackPersist is set by Execute around the handler of a write command
	// while a persister is installed: it makes do/doMulti count the
	// command's in-flight shard tasks (persistShardTasks) so the persist
	// layer can drain every post-mutation/pre-capture command before an
	// AOF rewrite cuts over (M5c, §13.1).
	trackPersist bool

	// Client introspection (M6c, §10.1): metaMu guards the fields the
	// client registry serves cross-goroutine (snapshot copies of the
	// conn-goroutine-owned Name/DB/User plus the last-command name), the
	// front-end kill hook, and the surface label. lastActivityUnix is an
	// atomic so idle time reads never block on the mutex.
	metaMu           sync.Mutex
	lastCmd          string
	metaDB           int
	metaName         string
	metaUser         string
	metaSubs         int
	metaPsubs        int
	surface          string
	onKill           func()
	lastActivityUnix atomic.Int64
}

// WatchRef is one WATCHed key's dirty-check state: the logical DB, the
// key, and the (epoch, version) sample taken by Shard.WatchVersion.
type WatchRef struct {
	DB         int
	Key        string
	Epoch, Ver uint64
}

// clearTx leaves multi mode: the queue, the queue-error flag, and all
// watched keys are dropped. EXEC (whatever its outcome) and DISCARD both
// end here.
func (cs *ConnState) clearTx() {
	cs.Multi = false
	cs.Queue = nil
	cs.QueueErr = false
	cs.Watch = nil
}

// Engine executes commands against the shard engine, holding the
// server-wide mutable knobs (requirepass, maxmemory, …) that CONFIG SET
// and AUTH touch.
type Engine struct {
	Shards   *shard.Engine
	PubSub   *pubsub.Broker // classic pub/sub registry (M3); channels are global, not per-DB
	Version  string         // Ultima build version, for INFO
	Started  time.Time
	RunID    string
	RespPort int

	requirePass atomic.Value // string
	save        atomic.Value // string
	appendOnly  atomic.Bool

	// persister is the M5c persistence sink (lib/persist.Manager via the
	// Persister interface), installed once at startup after restore; nil
	// in bare test engines. See aof.go for the capture/rewrite rules.
	persister Persister

	// Keyspace notifications (M5): notifyFlags is the parsed
	// notify-keyspace-events class bitmask (hot-path gate in
	// notifyKeyspace); CONFIG GET renders it back to the canonical
	// string (notifyFlagsToString), as Redis does.
	notifyFlags atomic.Uint64

	clientID   atomic.Uint64
	conns      atomic.Int64
	totalConns atomic.Int64
	totalCmds  atomic.Int64

	// blockedClients counts connections currently parked in a blocking
	// command (BLPOP…BZMPOP), surfaced as INFO blocked_clients.
	blockedClients atomic.Int64

	// Persist-drain counters (M5c AOF rewrite, §13.1). A write command's
	// AOF record is appended AFTER its mutation (capturePersist runs when
	// the handler returns), so a rewrite that dumps live state must first
	// drain commands sitting in that gap — otherwise the mutation is in
	// the dump AND its record in the rewrite backlog, duplicating
	// non-idempotent effects (INCR, RPUSH) on replay. The counters:
	//   persistInFlight   write commands between handler start and capture
	//                     end (EXEC excluded; cmdExec tracks inner commands);
	//   persistShardTasks such commands' submitted-but-unfinished shard
	//                     tasks (only while cs.trackPersist);
	//   blockParked       such commands parked on a blocking-op channel
	//                     (no mutation in flight while parked).
	// Under PauseAll a command's contribution to persistInFlight is always
	// matched by one to the other two unless it is mid-capture, so
	// PersistQuiesced's equality check finds exactly the drained state.
	persistInFlight   atomic.Int64
	persistShardTasks atomic.Int64
	blockParked       atomic.Int64

	// Monitors (§6.2 MonitorEvent feed for the gRPC Monitor stream):
	// monitorN is the hot-path gate (one atomic load per command);
	// monitorMu guards the sink map for register/deregister/fan-out.
	monitorN   atomic.Int64
	monitorSeq atomic.Uint64
	monitorMu  sync.Mutex
	monitors   map[uint64]func(MonitorEvent)

	// Scripts is the M8 Lua scripting manager (lib/scripting), installed
	// at startup; nil in bare test engines (EVAL then reports scripting
	// unavailable).
	Scripts *scripting.Manager

	// logger is the server logger (scripting bridge diagnostics); nil
	// falls back to slog.Default().
	log *slog.Logger

	// scriptMaxMemoryMB mirrors the startup config for CONFIG GET
	// (script-max-memory-mb); the budget itself is baked into the
	// scripting engine's VM factory at construction.
	scriptMaxMemoryMB int

	// Client registry (M6c, §10.1 /clients): every ConnState made by
	// NewConnState is registered until CloseConn. Synthetic connections
	// (AOF replay, HTTP key preview) build ConnState directly and never
	// appear here.
	clientsMu sync.Mutex
	clients   map[uint64]*ConnState

	// Slowlog ring and per-command latency stats (M6c, §10.1
	// /slowlog, /latency); slowlogSlowerThan/slowlogMaxLen are the
	// CONFIG-visible knobs (Redis defaults 10000 µs / 128 entries).
	slowlog           slowlogRing
	latency           latencyTable
	slowlogSlowerThan atomic.Int64
	slowlogMaxLen     atomic.Int64
}

// NewEngine wraps sh with the command layer. respPort feeds INFO.
func NewEngine(sh *shard.Engine, version string, respPort int) *Engine {
	e := &Engine{
		Shards:   sh,
		Version:  version,
		Started:  time.Now(),
		RunID:    genRunID(),
		RespPort: respPort,
	}
	e.clients = make(map[uint64]*ConnState)
	e.latency.m = make(map[string]*latencyStat)
	e.slowlogSlowerThan.Store(10000) // Redis slowlog-log-slower-than default
	e.slowlogMaxLen.Store(128)       // Redis slowlog-max-len default
	e.PubSub = pubsub.New(func(pattern, s string) bool {
		return GlobMatch([]byte(pattern), []byte(s))
	})
	e.monitors = map[uint64]func(MonitorEvent){}
	e.requirePass.Store("")
	e.save.Store("3600 1 300 100 60 10000")
	// Expiry-driven keyspace notifications (M5): the shard engine reports
	// passive/active expiry deletions; route them to the broker. The M5c
	// persister additionally receives them as synthesized DEL records
	// (AOF capture of shard-originated removals, §13.1).
	sh.SetOnKeyGone(func(db int, key, reason string) {
		e.notifyKeyspace(db, key, reason)
		if p := e.persister; p != nil {
			p.LogKeyGone(db, key)
		}
	})
	return e
}

// genRunID returns a 40-hex-char run id, like Redis's.
func genRunID() string {
	var b [20]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "0000000000000000000000000000000000000000"
	}
	return hex.EncodeToString(b[:])
}

// RequirePass returns the current requirepass ("" = auth disabled).
func (e *Engine) RequirePass() string { return e.requirePass.Load().(string) }

// SetRequirePass updates requirepass (CONFIG SET requirepass).
func (e *Engine) SetRequirePass(pw string) { e.requirePass.Store(pw) }

// SetSaveString replaces the save-rules string (config file at startup;
// CONFIG SET goes through configParams, which also notifies the
// persister).
func (e *Engine) SetSaveString(v string) { e.save.Store(v) }

// SetAppendOnlyFlag syncs the appendonly flag from the config file at
// startup (CONFIG SET appendonly goes through configParams).
func (e *Engine) SetAppendOnlyFlag(on bool) { e.appendOnly.Store(on) }

// MaxMemory returns the configured maxmemory in bytes (0 = unlimited).
// The value lives on the shard engine, which enforces it (M5b eviction).
func (e *Engine) MaxMemory() int64 { return e.Shards.MaxMemory() }

// SetLogger installs the server logger (startup).
func (e *Engine) SetLogger(l *slog.Logger) { e.log = l }

// SetScriptMaxMemoryMB records the per-VM Lua budget for CONFIG GET.
func (e *Engine) SetScriptMaxMemoryMB(n int) { e.scriptMaxMemoryMB = n }

// ScriptMaxMemoryMB returns the configured per-VM Lua budget (MB).
func (e *Engine) ScriptMaxMemoryMB() int { return e.scriptMaxMemoryMB }

// logger returns the server logger, defaulting when unset (tests).
func (e *Engine) logger() *slog.Logger {
	if e.log != nil {
		return e.log
	}
	return slog.Default()
}

// SetMaxMemory updates maxmemory (config file, CONFIG SET).
func (e *Engine) SetMaxMemory(n int64) { e.Shards.SetMaxMemory(n) }

// NewConnState registers a connection and returns its state.
func (e *Engine) NewConnState(addr string) *ConnState {
	id := e.clientID.Add(1) + 2 // Redis IDs start at 3 (0-2 are internal)
	e.conns.Add(1)
	e.totalConns.Add(1)
	cs := &ConnState{Proto: 2, ID: id, Addr: addr, Created: time.Now()}
	cs.lastActivityUnix.Store(cs.Created.Unix())
	e.clientsMu.Lock()
	e.clients[id] = cs
	e.clientsMu.Unlock()
	return cs
}

// CloseConn deregisters a connection: its pub/sub subscriptions are
// dropped from the broker, its MONITOR feed (M6d) is detached,
// transaction/watch state is cleared, the client-registry entry (M6c) is
// removed, and the client counter is decremented.
func (e *Engine) CloseConn(cs *ConnState) {
	if cs == nil {
		return
	}
	e.PubSub.UnsubscribeAll(cs.ID)
	cs.subs, cs.psubs = nil, nil
	if cs.monitorCancel != nil {
		cs.monitorCancel()
		cs.monitorCancel = nil
	}
	cs.clearTx()
	e.conns.Add(-1)
	e.clientsMu.Lock()
	delete(e.clients, cs.ID)
	e.clientsMu.Unlock()
}

// DrainOutbox returns and clears the extra reply frames accumulated by
// the last Execute (multi-frame subscribe acks, postponed self-addressed
// publish pushes). The front-end writes them after the command reply.
func (cs *ConnState) DrainOutbox() []resp.Value {
	out := cs.outbox
	cs.outbox = nil
	return out
}

// DeliverFunc returns the front-end push enqueue hook, non-nil once push
// mode has started (first subscription and the front-end set StartPush).
// The RESP front-end uses it to decide whether command replies must flow
// through the push queue to preserve ordering against async pushes.
func (cs *ConnState) DeliverFunc() func(resp.Value) { return cs.deliver }

// do runs fn inside the goroutine of the shard owning key, carrying the
// connection's transaction pause token (0 outside EXEC, §4.2). All
// command handlers submit per-key work through do/doMulti so EXEC can
// run them inside the paused engine.
//
// M9b: when a burst group task already runs on the key's shard goroutine
// (cs.inls slot set by ExecuteBurst), fn executes inline — the DoTok round
// trip would be a self-deadlock. A key routing to a different shard (never
// for burst-whitelisted commands) falls back to a normal handoff.
func (e *Engine) do(cs *ConnState, key []byte, fn func(s *shard.Shard)) {
	if cs.trackPersist {
		e.persistShardTasks.Add(1)
		defer e.persistShardTasks.Add(-1)
	}
	idx := e.Shards.ShardIndex(key)
	if inls := cs.inls; inls != nil {
		if s := inls[idx]; s != nil {
			fn(s)
			return
		}
	}
	e.Shards.DoTok(cs.tok, idx, fn)
}

// doMulti is the multi-key form of do (see shard.Engine.DoMultiTok).
// fn may run CONCURRENTLY on several shard goroutines: shared writes
// must be synchronized (atomic/mutex) or slot-indexed by key position.
func (e *Engine) doMulti(cs *ConnState, keys [][]byte, fn func(s *shard.Shard, idxs []int)) {
	if cs.trackPersist {
		e.persistShardTasks.Add(1)
		defer e.persistShardTasks.Add(-1)
	}
	e.Shards.DoMultiTok(cs.tok, keys, fn)
}

// PersistQuiesced reports whether no write command sits between its
// completed mutation and its persistence capture (the AOF append). The
// persist layer calls it in a loop while holding shard.Engine.PauseAll
// before an AOF rewrite cutover: with mutations frozen, persistInFlight
// exceeds persistShardTasks+blockParked exactly while such a command
// exists, and the double reads guard against sampling mid-transition.
func (e *Engine) PersistQuiesced() bool {
	s1 := e.persistInFlight.Load()
	d1 := e.persistShardTasks.Load() + e.blockParked.Load()
	s2 := e.persistInFlight.Load()
	d2 := e.persistShardTasks.Load() + e.blockParked.Load()
	return s1 == s2 && d1 == d2 && s1 == d1
}

// Execute runs one command. args[0] is the command name (any case).
// It never panics on client input; all errors are reply values.
func (e *Engine) Execute(cs *ConnState, args [][]byte) resp.Value {
	if len(args) == 0 {
		return errUnknownCommand("", nil)
	}
	e.totalCmds.Add(1)
	cs.lastActivityUnix.Store(time.Now().Unix()) // M6c idle-time tracking
	name := lowerASCII(args[0])
	def, ok := table[name]

	// Queue gate (Redis queueMultiCommand, §4.2): inside MULTI every
	// command except the transaction-control set is queued instead of
	// executed. A queue-time failure (unknown command, bad arity) dirties
	// the transaction so EXEC aborts with EXECABORT. An unknown command
	// dirties even before the NOAUTH gate, as in Redis processCommand.
	queueable := cs.Multi
	switch name {
	case "exec", "discard", "multi", "watch", "quit", "reset":
		queueable = false
	}
	if queueable && !ok {
		cs.QueueErr = true
		return errUnknownCommand(string(args[0]), args[1:])
	}
	if !ok {
		return errUnknownCommand(string(args[0]), args[1:])
	}

	// NOAUTH gate: with requirepass set, only AUTH/HELLO/QUIT/RESET run
	// unauthenticated (Redis semantics).
	if pw := e.RequirePass(); pw != "" && !cs.Authed {
		switch name {
		case "auth", "hello", "quit", "reset":
		default:
			return resp.Err("NOAUTH Authentication required.")
		}
	}

	// Arity: positive = exact, negative = at least -arity.
	if (def.Arity > 0 && len(args) != def.Arity) ||
		(def.Arity < 0 && len(args) < -def.Arity) {
		if queueable {
			cs.QueueErr = true
		}
		return errArity(def.FullName())
	}

	// Subscribe-mode gate (Redis processCommand, verified against
	// 7.2.7): a RESP2 connection with live subscriptions may run only
	// the (P)SUBSCRIBE/(P)UNSUBSCRIBE family, PING, QUIT and RESET;
	// RESP3 connections are not gated at all. Unknown commands and
	// arity errors (above) fire before this gate, as does a container
	// command with an unresolvable subcommand — for those the handler's
	// own "unknown subcommand" error reaches the client (Redis fails
	// command lookup before the gate). EXEC is special: its rejection
	// is wrapped in EXECABORT with the reason embedded.
	if cs.Proto == 2 && len(cs.subs)+len(cs.psubs) > 0 {
		switch name {
		case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ping", "quit", "reset":
		default:
			if fn := gatedFullname(name, args); fn != "" {
				gateMsg := "Can't execute '" + fn + "': only (P|S)SUBSCRIBE / " +
					"(P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
				if name == "exec" {
					return resp.Err("EXECABORT Transaction discarded because of: " + gateMsg)
				}
				return resp.Err("ERR " + gateMsg)
			}
		}
	}

	// BUSY gate (M8, Redis's lua_timedout — probed 7.2.7): while a script
	// runs past lua-time-limit, only SCRIPT KILL passes (plus the
	// allow_busy connection/transaction commands; Ultima has no SHUTDOWN).
	if e.Scripts != nil && e.Scripts.BusyTimeout() {
		allowed := false
		switch name {
		case "script", "function":
			allowed = len(args) > 1 && lowerASCII(args[1]) == "kill"
		case "multi", "discard", "watch", "unwatch", "auth", "hello", "quit", "reset":
			allowed = true
		}
		if !allowed {
			return resp.Err("BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.")
		}
	}

	// OOM gate (Redis processCommand's maxmemory block, verified against
	// 7.2.7): while over maxmemory, a denyoom command is rejected with the
	// OOM error; a command QUEUED inside MULTI is rejected whatever its
	// flags (the queue-time error dirties the transaction, so EXEC aborts
	// with "previous errors"); and EXEC of a transaction containing a
	// denyoom command aborts with the OOM reason embedded. With an
	// eviction policy active the gate first attempts eviction
	// (EvictNow — the performEvictions analogue) and rejects only when
	// eviction cannot get back under the limit; noeviction rejects
	// outright. EXEC/DISCARD/MULTI/WATCH/QUIT/RESET are never gated.
	if e.Shards.OverMemory() {
		outOfMem := true
		if e.Shards.Policy() != shard.PolicyNoEviction {
			outOfMem = e.Shards.EvictNow(cs.tok)
		}
		if outOfMem {
			switch {
			case name == "exec" && cs.queueHasDenyOOM():
				cs.clearTx()
				return resp.Err("EXECABORT Transaction discarded because of: " + errOOMText)
			case queueable:
				cs.QueueErr = true
				return errOOM
			case slices.Contains(def.Flags, "denyoom"):
				return errOOM
			}
		}
	}

	if queueable {
		cs.Queue = append(cs.Queue, cloneArgs(args))
		return replyQueued
	}
	// M5c persist-drain tracking (see persistInFlight): cover write
	// commands from before the handler until after the capture. EXEC is
	// excluded — it can block on txMu (PauseAll), which the rewrite's
	// drain must not wait on; cmdExec tracks its inner commands instead.
	track := e.persister != nil && name != "exec" && slices.Contains(def.Flags, "write")
	if track {
		cs.trackPersist = true
		e.persistInFlight.Add(1)
	}
	start := time.Now() // M6c slowlog/latency measurement (§10.1)
	v := def.Handler(e, cs, args)
	e.noteDuration(cs, name, args, start)
	e.capturePersist(cs, def, name, args, v)
	if track {
		e.persistInFlight.Add(-1)
		cs.trackPersist = false
	}
	e.notifyMonitors(cs, args)
	cs.noteCommand(name)
	return v
}

// queueHasDenyOOM reports whether any command queued in the current
// transaction carries the denyoom flag — the EXEC half of the OOM gate
// (Redis's `c->mstate.cmd_flags & CMD_DENYOOM` check).
func (cs *ConnState) queueHasDenyOOM() bool {
	for _, q := range cs.Queue {
		if len(q) == 0 {
			continue
		}
		if def, ok := table[lowerASCII(q[0])]; ok && slices.Contains(def.Flags, "denyoom") {
			return true
		}
	}
	return false
}

// MonitorEvent is one executed command as reported to MONITOR streams
// (design doc §6.2). Args is a deep copy safe for the sink to retain;
// credentials never appear in it (AUTH and HELLO-with-AUTH are redacted
// the way Redis redacts them from MONITOR output).
type MonitorEvent struct {
	When time.Time
	DB   int
	Addr string
	ID   uint64   // connection that executed the command (ConnState.ID)
	Args [][]byte // Args[0] is the command name as the client sent it
}

// AddMonitor registers fn to receive a MonitorEvent for every command
// executed (after execution, on the executing connection's goroutine —
// sinks must be cheap and non-blocking; a full queue should drop or
// disconnect, not stall the engine). Commands queued inside MULTI are not
// reported individually: MONITOR sees the EXEC. The returned func
// deregisters. The hot path costs one atomic load when no monitors are
// registered.
func (e *Engine) AddMonitor(fn func(MonitorEvent)) (cancel func()) {
	id := e.monitorSeq.Add(1)
	e.monitorMu.Lock()
	e.monitors[id] = fn
	e.monitorMu.Unlock()
	e.monitorN.Add(1)
	return func() {
		e.monitorMu.Lock()
		delete(e.monitors, id)
		e.monitorMu.Unlock()
		e.monitorN.Add(-1)
	}
}

// notifyMonitors fans one executed command out to the registered monitors.
func (e *Engine) notifyMonitors(cs *ConnState, args [][]byte) {
	if e.monitorN.Load() == 0 {
		return
	}
	ev := MonitorEvent{When: time.Now(), DB: cs.DB, Addr: cs.Addr, ID: cs.ID, Args: monitorArgs(args)}
	e.monitorMu.Lock()
	defer e.monitorMu.Unlock()
	for _, fn := range e.monitors {
		fn(ev)
	}
}

// notifyMonitorsLua fans a script-invoked command (redis.call) out to the
// monitors in Redis's form (probed 7.2.7): the address field is "lua" and
// the argv passes verbatim — AUTH can't appear (it is noscript).
func (e *Engine) notifyMonitorsLua(cs *ConnState, args [][]byte) {
	if e.monitorN.Load() == 0 {
		return
	}
	ev := MonitorEvent{When: time.Now(), DB: cs.DB, Addr: "lua", ID: cs.ID, Args: cloneArgs(args)}
	e.monitorMu.Lock()
	defer e.monitorMu.Unlock()
	for _, fn := range e.monitors {
		fn(ev)
	}
}

// monitorArgs copies args for the monitor feed, redacting credentials:
// AUTH collapses to just its name and HELLO keeps only its protocol
// version, matching Redis's MONITOR redaction.
func monitorArgs(args [][]byte) [][]byte {
	name := lowerASCII(args[0])
	switch name {
	case "auth":
		return [][]byte{[]byte("auth")}
	case "hello":
		// Clone: the event outlives the command's read batch (async
		// monitor streams), and M9c redcon aliases args into the read
		// buffer (see the fork note in lib/resp/redcon.go readCommands).
		out := cloneArgs(args[:1])
		if len(args) > 1 && (string(args[1]) == "2" || string(args[1]) == "3") {
			out = append(out, dupBytes(args[1]))
		}
		return out
	default:
		return cloneArgs(args)
	}
}

// containerSubs maps each container command Ultima implements to its
// known subcommands, for the subscribe-mode gate's fullname rendering
// (Redis reports "config|get"-style canonical names there).
var containerSubs = map[string]map[string]struct{}{
	"config":   {"get": {}, "set": {}},
	"client":   {"setname": {}, "getname": {}, "id": {}, "setinfo": {}},
	"command":  {"count": {}, "info": {}},
	"pubsub":   {"channels": {}, "numsub": {}, "numpat": {}},
	"script":   {"load": {}, "exists": {}, "flush": {}, "kill": {}, "debug": {}, "help": {}},
	"function": {"load": {}, "delete": {}, "flush": {}, "list": {}, "show": {}, "diff": {}, "compare": {}, "path": {}, "dump": {}, "restore": {}, "stats": {}, "kill": {}, "help": {}},
}

// gatedFullname renders the canonical fullname Redis reports in the
// subscribe-mode gate error: "name|sub" for container commands whose
// subcommand resolves, the bare name otherwise. It returns "" for a
// container command whose subcommand does not resolve: Redis fails
// command lookup before the gate, so the handler's own unknown-
// subcommand error must reach the client instead of the gate error.
func gatedFullname(name string, args [][]byte) string {
	subs, container := containerSubs[name]
	if !container || len(args) < 2 {
		return name
	}
	sub := lowerASCII(args[1])
	if _, ok := subs[sub]; ok {
		return name + "|" + sub
	}
	return ""
}

// cloneArgs deep-copies a command line for the MULTI queue; EXEC must be
// immune to the client (or front-end) mutating or reusing the buffers.
func cloneArgs(args [][]byte) [][]byte {
	out := make([][]byte, len(args))
	for i, a := range args {
		b := make([]byte, len(a))
		copy(b, a)
		out[i] = b
	}
	return out
}

// --- shared reply helpers -------------------------------------------------

func errArity(fullname string) resp.Value {
	return resp.Err(fmt.Sprintf("ERR wrong number of arguments for '%s' command", fullname))
}

var (
	errSyntax    = resp.Err("ERR syntax error")
	errNotInt    = resp.Err("ERR value is not an integer or out of range")
	errIncrOvf   = resp.Err("ERR increment or decrement would overflow")
	errDecrOvf   = resp.Err("ERR decrement would overflow")
	errWrongType = resp.Err("WRONGTYPE Operation against a key holding the wrong kind of value")
	replyOK      = resp.Simple("OK")

	// errOOMText is Redis 7.2.7's shared.oomerr message; errOOM is the
	// denyoom rejection of the maxmemory gate.
	errOOMText = "OOM command not allowed when used memory > 'maxmemory'."
	errOOM     = resp.Err(errOOMText)
)

// errUnknownCommand matches Redis: name as given (≤128 bytes), up to 19
// leading args each quoted and truncated to 128 bytes, trailing space.
func errUnknownCommand(name string, args [][]byte) resp.Value {
	var sb strings.Builder
	sb.WriteString("ERR unknown command '")
	if len(name) > 128 {
		name = name[:128]
	}
	sb.WriteString(name)
	sb.WriteString("', with args beginning with: ")
	for i, a := range args {
		if i >= 19 {
			break
		}
		s := string(a)
		if len(s) > 128 {
			s = s[:128]
		}
		sb.WriteByte('\'')
		sb.WriteString(s)
		sb.WriteString("' ")
	}
	return resp.Err(sb.String())
}

// lowerASCII lowercases b (command names are ASCII) without allocating
// when already lowercase.
func lowerASCII(b []byte) string {
	for _, c := range b {
		if c >= 'A' && c <= 'Z' {
			l := make([]byte, len(b))
			for i, c2 := range b {
				if c2 >= 'A' && c2 <= 'Z' {
					c2 += 'a' - 'A'
				}
				l[i] = c2
			}
			return string(l)
		}
	}
	return string(b)
}

// parseIntStrict mirrors Redis string2ll: optional '-', no '+' or spaces,
// no leading zeros ("0" itself is fine), range-checked int64.
func parseIntStrict(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	i := 0
	neg := false
	if b[0] == '-' {
		neg = true
		i = 1
		if len(b) == 1 {
			return 0, false
		}
	}
	if b[i] == '0' {
		if len(b)-i != 1 {
			return 0, false // leading zeros
		}
		if neg {
			return 0, false // "-0" is rejected by string2ll
		}
		return 0, true
	}
	var v uint64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + uint64(c-'0')
		if v > 1<<63 { // rejects 2^63 exactly; handled below for negatives
			return 0, false
		}
	}
	if neg {
		if v == 1<<63 {
			return -1 << 63, true
		}
		return -int64(v), true
	}
	if v >= 1<<63 {
		return 0, false
	}
	return int64(v), true
}

// parseCursor mirrors Redis's strtoul cursor parse: decimal, with a
// leading '-' wrapping into uint64 (SCAN -1 completes immediately).
func parseCursor(b []byte) (uint64, bool) {
	if v, ok := parseIntStrict(b); ok {
		return uint64(v), true // negative wraps, as strtoul does
	}
	return 0, false
}

// parseMemBytes parses a Redis memory value: integer with optional
// k/kb/m/mb/g/gb suffix (case-insensitive); plain numbers are bytes.
func parseMemBytes(b []byte) (int64, bool) {
	s := strings.ToLower(string(b))
	mult := int64(1)
	for _, suf := range []struct {
		s string
		m int64
	}{{"kb", 1 << 10}, {"mb", 1 << 20}, {"gb", 1 << 30}, {"k", 1 << 10}, {"m", 1 << 20}, {"g", 1 << 30}} {
		if strings.HasSuffix(s, suf.s) {
			mult = suf.m
			s = s[:len(s)-len(suf.s)]
			break
		}
	}
	v, ok := parseIntStrict([]byte(s))
	if !ok || v < 0 {
		return 0, false
	}
	if mult > 1 && v > (1<<62)/mult {
		return 0, false
	}
	return v * mult, true
}
