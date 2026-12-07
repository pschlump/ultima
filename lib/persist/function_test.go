package persist

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pschlump/ultima/lib/commands"
	"github.com/pschlump/ultima/lib/scripting"
	"github.com/pschlump/ultima/lib/shard"
)

const persistedFunctionLibrary = `#!lua name=persisted
redis.register_function('answer', function() return 42 end)
redis.register_function('writer', function(keys, args)
	return redis.call('SET', keys[1], args[1])
end)
`

func newFunctionEngine(t *testing.T) (*shard.Engine, *commands.Engine) {
	t.Helper()
	sh, eng := newCmdEngine(t)
	scripts, err := scripting.New(scripting.Config{
		LuaTimeLimitMs: 5000,
		HardDeadlineMs: 2000,
		MaxMemoryMB:    16,
		CompatVersion:  commands.CompatVersion,
		RunID:          eng.RunID,
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.Scripts = scripts
	t.Cleanup(func() { _ = scripts.Close() })
	return sh, eng
}

func TestFunctionSnapshotRoundTrip(t *testing.T) {
	dir := t.TempDir()
	_, engA := newFunctionEngine(t)
	managerA := NewManager(Config{Dir: dir, DbFilename: "dump.ultima", AppendFsync: "always"}, engA.Shards, testLogger())
	if err := managerA.Start(engA); err != nil {
		t.Fatal(err)
	}
	exec(t, engA, 0, "FUNCTION", "LOAD", persistedFunctionLibrary)
	exec(t, engA, 0, "FCALL", "writer", "1", "persisted:key", "value")
	if err := managerA.Save(); err != nil {
		t.Fatal(err)
	}
	managerA.Close()

	_, engB := newFunctionEngine(t)
	managerB := NewManager(Config{Dir: dir, DbFilename: "dump.ultima", AppendFsync: "always"}, engB.Shards, testLogger())
	if err := managerB.Start(engB); err != nil {
		t.Fatal(err)
	}
	defer managerB.Close()
	if got := exec(t, engB, 0, "FCALL", "answer", "0").Int; got != 42 {
		t.Fatalf("restored FCALL = %d, want 42", got)
	}
	if got := string(exec(t, engB, 0, "GET", "persisted:key").Blob); got != "value" {
		t.Fatalf("restored value = %q", got)
	}
}

func TestFunctionAOFRewriteRestoresInlineFileSource(t *testing.T) {
	dir := t.TempDir()
	libraryDir := t.TempDir()
	sourcePath := filepath.Join(libraryDir, "persisted.lua")
	if err := os.WriteFile(sourcePath, []byte(persistedFunctionLibrary), 0o644); err != nil {
		t.Fatal(err)
	}
	resolvedSourcePath, err := filepath.EvalSymlinks(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Dir: dir, DbFilename: "dump.ultima", AppendDirname: "appendonlydir", AppendOnly: true, AppendFsync: "always"}

	_, engA := newFunctionEngine(t)
	engA.Scripts.SetFunctionLibraryPath(libraryDir)
	managerA := NewManager(cfg, engA.Shards, testLogger())
	if err := managerA.Start(engA); err != nil {
		t.Fatal(err)
	}
	exec(t, engA, 0, "FUNCTION", "LOAD", "persisted.lua")
	exec(t, engA, 0, "FCALL", "writer", "1", "aof:key", "value")
	if err := managerA.BGRewriteAOF(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for managerA.rewriteRunning.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if managerA.rewriteRunning.Load() {
		t.Fatal("AOF rewrite did not finish")
	}
	managerA.Close()
	if err := os.Remove(sourcePath); err != nil {
		t.Fatal(err)
	}

	_, engB := newFunctionEngine(t)
	managerB := NewManager(cfg, engB.Shards, testLogger())
	if err := managerB.Start(engB); err != nil {
		t.Fatal(err)
	}
	defer managerB.Close()
	if info, ok := engB.Scripts.Library("persisted"); !ok || info.Origin != resolvedSourcePath {
		t.Fatalf("AOF-restored origin = %q, %v; want %q", info.Origin, ok, resolvedSourcePath)
	}
	if got := exec(t, engB, 0, "FCALL", "answer", "0").Int; got != 42 {
		t.Fatalf("AOF-restored FCALL = %d, want 42", got)
	}
	if got := string(exec(t, engB, 0, "GET", "aof:key").Blob); got != "value" {
		t.Fatalf("AOF-restored value = %q", got)
	}
}
