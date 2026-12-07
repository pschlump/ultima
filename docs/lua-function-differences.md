# Lua scripting and Functions in Ultima

Ultima supports both Redis programmability models:

- **Ephemeral scripts**: `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, and `SCRIPT`.
- **Persistent named functions**: `FUNCTION`, `FCALL`, and `FCALL_RO`.

Ultima also adds file-based library loading, source inspection, and comparison
commands for operating Lua libraries as server-side stored procedures.

The implementation uses the pure-Go **Lua 5.5.1** engine. Redis 7.2 uses Lua
5.1, so the command model is similar but the language dialect and available
libraries are not identical.

## Ephemeral scripts

The basic forms are:

```text
EVAL <lua-source> <numkeys> [key ...] [arg ...]
EVALSHA <sha1> <numkeys> [key ...] [arg ...]
EVAL_RO <lua-source> <numkeys> [key ...] [arg ...]
EVALSHA_RO <sha1> <numkeys> [key ...] [arg ...]
```

Inside an ephemeral script:

- `KEYS` is a 1-based array containing the declared key names.
- `ARGV` is a 1-based array containing the remaining arguments.
- Strings are binary-safe, including embedded NUL bytes.

Example:

```text
EVAL "return {KEYS[1], ARGV[1], ARGV[2]}" 1 user:42 Alice Administrator
```

Use `0` when the script takes no keys:

```text
EVAL "return 1 + 1" 0
```

`SCRIPT LOAD` compiles source and returns its SHA-1. `EVALSHA` runs that cached
source without sending it again:

```text
SCRIPT LOAD "return redis.call('INCRBY', KEYS[1], ARGV[1])"
EVALSHA <sha1> 1 counter:visits 5
SCRIPT EXISTS <sha1>
SCRIPT FLUSH [SYNC|ASYNC]
```

The script cache is volatile. It is lost on restart or `SCRIPT FLUSH`, so
clients must retain the source and recover from `NOSCRIPT` by using `EVAL` or
reloading it. `SCRIPT LOAD` is not a persistent stored-procedure mechanism.
`SCRIPT DEBUG` is recognized but unsupported.

## Redis-style Functions

A library begins with a metadata line and registers one or more named
callbacks:

```lua
#!lua name=counters

local function increment(keys, args)
  local amount = args[1] or '1'
  return redis.call('INCRBY', keys[1], amount)
end

local function current(keys, args)
  return redis.call('GET', keys[1])
end

redis.register_function('increment', increment)
redis.register_function{
  function_name='current',
  callback=current,
  flags={'no-writes'},
  description='Return the current counter value'
}
```

Load inline source and call the functions:

```text
FUNCTION LOAD <library-source>
FCALL increment 1 counter:visits 5
FCALL_RO current 1 counter:visits
```

Callbacks receive `(keys, args)` rather than using the ephemeral-script `KEYS`
and `ARGV` globals. Function names are unique across all loaded libraries.
Library-local helper functions and upvalues are retained between calls, so a
library can share code and maintain invocation-local runtime state. Persistent
application state should still be stored in the keyspace.

`FUNCTION LOAD REPLACE` replaces a complete library. Individual callbacks
cannot be patched independently.

### Read-only and execution flags

The named registration form accepts these flags:

- `no-writes`: reject all write commands made by the callback and permit
  execution through `FCALL_RO`.
- `allow-oom`: allow inner commands that would otherwise be rejected by the
  script OOM gate.
- `allow-stale`, `no-cluster`, and `allow-cross-slot-keys`: accepted for source
  compatibility; Ultima is single-node and does not have Redis Cluster's stale
  replica or cross-slot cases.

`FCALL_RO` requires the callback to have `no-writes`. A callback without that
flag is rejected even if its implementation only reads data. `FCALL` also
enforces `no-writes` when the flag is present.

Top-level library registration code cannot call `redis.call`; database commands
are available while a registered callback is executing.

### Function management commands

| Command | Purpose |
|---|---|
| `FUNCTION LOAD [REPLACE] [ORIGIN <path>] <source-or-file>` | Validate and load a complete library; `ORIGIN` is replay metadata |
| `FUNCTION DELETE <library>` | Delete a library and all of its callbacks |
| `FUNCTION FLUSH [SYNC\|ASYNC]` | Delete every library; both modes currently complete synchronously |
| `FUNCTION LIST [LIBRARYNAME <name>] [WITHCODE]` | List libraries and callback metadata, optionally with source |
| `FUNCTION SHOW <library>` | Inspect source, SHA-256, file origin, and callback metadata |
| `FUNCTION DIFF <library> [file]` | Compare loaded and on-disk source; `COMPARE` is an alias |
| `FUNCTION PATH` | Show configured source search directories |
| `FUNCTION DUMP` | Serialize all loaded libraries and source |
| `FUNCTION RESTORE <payload> [APPEND\|REPLACE\|FLUSH]` | Restore a dump using the selected conflict policy |
| `FUNCTION STATS` | Show the running callback and library/function counts |
| `FUNCTION KILL` | Kill a running callback when it has not written |
| `FUNCTION HELP` | Show command help |

`APPEND` is the default restore mode and rejects existing libraries. `REPLACE`
replaces libraries present in the payload while preserving others. `FLUSH`
replaces the entire function registry. Restore validates and compiles the whole
payload before changing the loaded registry.

The dump payload is Ultima's portable JSON source format, not a Redis RDB or
Redis `FUNCTION DUMP` payload.

### Inspecting source

`FUNCTION LIST WITHCODE` includes each library's original source in the
`library_code` field. For one library, `FUNCTION SHOW` returns:

- `library_name`
- `engine` (`LUA`)
- `library_code`
- `sha256`
- `origin` (the resolved file path, or null for inline source)
- `functions`, including names, descriptions, and flags

## File-based library loading

Set `script.function_library_path` in the JSON configuration:

```json
{
  "script": {
    "function_library_path": "./functions:/opt/ultima/functions"
  }
}
```

The value uses the operating system's path-list syntax: colon-separated on
Unix-like systems and semicolon-separated on Windows. The default is
`./functions`. It is also visible and mutable through:

```text
CONFIG GET function-library-path
CONFIG SET function-library-path ./functions:/opt/ultima/functions
FUNCTION PATH
```

When the final `FUNCTION LOAD` argument begins with `#!`, it is treated as
inline source. Otherwise it is treated as a relative file name and resolved in
search-path order:

```text
FUNCTION LOAD counters.lua
FUNCTION LOAD REPLACE counters.lua
```

Absolute paths and `..` traversal are rejected. Symbolic links that resolve
outside the configured directories are also rejected.

A successful file load records the resolved origin and the SHA-256 of the exact
loaded bytes. Persistence records the source itself, not the file name, so AOF
or snapshot recovery does not require the original file to remain present.

### Comparing loaded source with a file

```text
FUNCTION DIFF counters
FUNCTION DIFF counters counters.lua
FUNCTION COMPARE counters counters.lua
```

With no file argument, Ultima rereads the origin used when the library was
loaded. Inline libraries therefore require an explicit file argument. The
result is a map containing:

- `status`: `same` or `different`
- `loaded_sha256`
- `file_sha256`
- `path`
- `library_name`

A different result does not reload the file. Use `FUNCTION LOAD REPLACE` after
reviewing it.

## Calling Ultima commands from Lua

Both scripts and callbacks can use:

```lua
redis.call(command, arg1, arg2, ...)
redis.pcall(command, arg1, arg2, ...)
```

`redis.call()` raises command errors and normally aborts execution.
`redis.pcall()` returns an error table such as `{err="..."}` for handling in
Lua.

Example compare-and-set script:

```text
EVAL "
  local current = redis.call('GET', KEYS[1])
  if current == ARGV[1] then
    return redis.call('SET', KEYS[1], ARGV[2])
  end
  return 0
" 1 config:color blue green
```

Example callback error handling:

```lua
local result = redis.pcall('INCR', keys[1])
if result.err then
  return redis.error_reply('ERR counter is not numeric')
end
return result
```

Any registered command can be called unless marked `noscript`. Prohibited
commands include nested scripting commands, transaction control, subscription
commands, authentication/connection control, `CONFIG`, `CLIENT`, `MONITOR`, and
persistence administration. Blocking commands such as `BLPOP` take their
non-blocking path inside Lua.

Command arguments must be strings or numbers. Convert booleans, `nil`, or other
values explicitly before passing them.

## Redis helper API

Ultima provides:

```lua
redis.call(...)
redis.pcall(...)
redis.error_reply(message)
redis.status_reply(message)
redis.sha1hex(value)
redis.log(level, message)
redis.setresp(2 or 3)
redis.register_function(...) -- library registration only
```

Constants:

```lua
redis.LOG_DEBUG
redis.LOG_VERBOSE
redis.LOG_NOTICE
redis.LOG_WARNING
redis.REDIS_VERSION       -- "7.2.7", the compatibility target
```

`redis.register_function(name, callback)` and the named-argument form are
available only while loading a library. The registration hook is removed before
callbacks can be invoked.

## Available Lua libraries and sandbox

The sandbox provides Lua base functions plus:

- `table`
- `string`
- `math`
- `coroutine`
- `utf8`

It excludes `io`, `os`, `package`, `debug`, `channel`, `require`, `loadfile`,
`dofile`, `load`, and `warn`. Scripts cannot access the host filesystem,
network, or arbitrary system calls. The separate `FUNCTION LOAD` file resolver
is a server administration feature, not a Lua filesystem API.

Globals and existing library tables are read-only. Use `local` for variables
and helper functions. Ephemeral `KEYS` and `ARGV` tables are writable and are
freshly populated for each invocation.

Redis includes `cjson`, `cmsgpack`, `struct`, and `bit`; Ultima does not
currently provide those libraries. Because Ultima uses Lua 5.5.1 rather than
Redis's Lua 5.1:

- Use `table.unpack(...)` instead of the old global `unpack(...)`.
- Lua 5.5 integer and native bitwise-operator semantics are available.
- Some compile and runtime error messages differ.
- Large integer literals can remain lossless where Lua 5.1 floats would round.

## Return-value conversion

| Lua result | Client reply |
|---|---|
| Number | Integer; fractional part truncated toward zero |
| String | Binary-safe string |
| `true` | Integer `1` under default RESP2 behavior |
| `false` or `nil` | Null |
| Array-like table | Array reply, stopping at the first hole |
| `{err="message"}` | Error reply |
| `{ok="message"}` | Simple status reply |
| `{map={...}}` | Map, flattened for RESP2 clients |
| `{set={...}}` | Set, represented as an array for RESP2 clients |
| `{double=2.5}` | Double, represented as a string for RESP2 clients |

Only the first returned value is used. Associative table fields are ignored
unless a special `map`, `set`, `double`, `ok`, or `err` wrapper is used.

Under default RESP2 conversion, command null replies become Lua `false`,
status replies become `{ok="..."}`, and aggregates become arrays. Use
`redis.setresp(3)` for map, set, double, nil, and boolean RESP3 forms.

## Atomicity, limits, and persistence

`EVAL` and `FCALL` run while holding Ultima's cross-shard pause, so other
keyspace operations cannot interleave. They can also be queued inside
`MULTI`/`EXEC`.

Atomic visibility is not rollback. Writes made before a Lua error or watchdog
kill remain applied. Inner write commands are captured individually for
persistence; `EVAL` and `FCALL` themselves are not replayed.

Default execution controls are:

- Soft busy limit: `script.lua_time_limit_ms = 5000`
- Hard watchdog: `script.script_hard_deadline_ms = 30000`
- Lua memory budget: `script.script_max_memory_mb = 64` per VM

After the soft limit, other clients can receive `BUSY`. `SCRIPT KILL` and
`FUNCTION KILL` can terminate execution only before a successful write. The
hard watchdog can eventually kill even a writer; partial effects remain.

Function libraries are database-managed state:

- AOF capture writes `FUNCTION LOAD`, `DELETE`, `FLUSH`, and `RESTORE` as
  appropriate, canonicalizing file loads to inline source.
- Snapshot format v2 stores every library's name, source, and origin. Version 1
  snapshots remain readable.
- AOF rewrites emit current libraries as inline `FUNCTION LOAD REPLACE`
  commands before keyspace state.

Ephemeral `EVAL` cache entries are not included in that persistence.
