package commands

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pschlump/ultima/lib/resp"
)

const functionTestLibrary = `#!lua name=mylib
local calls = 0
redis.register_function('answer', function(keys, args) return 42 end)
redis.register_function('next', function(keys, args)
	calls = calls + 1
	return calls
end)
redis.register_function('echo', function(keys, args) return {keys[1], args[1]} end)
redis.register_function('writer', function(keys, args)
	return redis.call('SET', keys[1], args[1])
end)
redis.register_function('reader', function(keys, args)
	return redis.call('GET', keys[1])
end)
redis.register_function{
	function_name='readflag',
	callback=function(keys, args) return redis.call('GET', keys[1]) end,
	flags={'no-writes'},
	description='read a key'
}
redis.register_function{
	function_name='badread',
	callback=function(keys, args) return redis.call('SET', keys[1], args[1]) end,
	flags={'no-writes'}
}
redis.register_function('boom', function(keys, args) error('bad') end)
`

func functionArgs(name string, args ...string) [][]byte {
	out := [][]byte{[]byte(name)}
	for _, arg := range args {
		out = append(out, []byte(arg))
	}
	return out
}

func functionMapValue(t *testing.T, v resp.Value, key string) resp.Value {
	t.Helper()
	if v.Kind != resp.KindMap {
		t.Fatalf("reply kind = %v, want map: %+v", v.Kind, v)
	}
	for i := 0; i+1 < len(v.Arr); i += 2 {
		if string(v.Arr[i].Blob) == key {
			return v.Arr[i+1]
		}
	}
	t.Fatalf("map key %q missing: %+v", key, v)
	return resp.Value{}
}

func TestFunctionLoadAndCall(t *testing.T) {
	e, cs := newScriptEngine(t)
	if v := e.Execute(cs, functionArgs("FUNCTION", "LOAD", functionTestLibrary)); v.Kind != resp.KindSimpleString || v.Str != "mylib" {
		t.Fatalf("FUNCTION LOAD = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "LOAD", functionTestLibrary)); v.Kind != resp.KindError {
		t.Fatalf("duplicate LOAD = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "answer", "0")); v.Int != 42 {
		t.Fatalf("FCALL answer = %+v", v)
	}
	for want := int64(1); want <= 2; want++ {
		if v := e.Execute(cs, functionArgs("FCALL", "next", "0")); v.Int != want {
			t.Fatalf("FCALL next = %+v, want %d", v, want)
		}
	}
	if v := e.Execute(cs, functionArgs("FCALL", "echo", "1", "key", "arg")); len(v.Arr) != 2 || string(v.Arr[0].Blob) != "key" || string(v.Arr[1].Blob) != "arg" {
		t.Fatalf("FCALL echo = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "writer", "1", "fk", "fv")); v.Str != "OK" {
		t.Fatalf("FCALL writer = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("GET", "fk")); string(v.Blob) != "fv" {
		t.Fatalf("GET after writer = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL_RO", "reader", "1", "fk")); v.Kind != resp.KindError || !strings.Contains(v.Str, "write flag") {
		t.Fatalf("FCALL_RO writer-flag function = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL_RO", "readflag", "1", "fk")); string(v.Blob) != "fv" {
		t.Fatalf("FCALL_RO readflag = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "badread", "1", "fk", "no")); v.Kind != resp.KindError || !strings.Contains(v.Str, "Write commands are not allowed") {
		t.Fatalf("no-writes write = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "missing", "0")); v.Str != "ERR Function not found" {
		t.Fatalf("missing function = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "boom", "0")); v.Kind != resp.KindError || !strings.Contains(v.Str, "user_function:") || !strings.Contains(v.Str, "script: boom") {
		t.Fatalf("boom = %+v", v)
	}
}

func TestFunctionInspectionDeleteAndStats(t *testing.T) {
	e, cs := newScriptEngine(t)
	e.Execute(cs, functionArgs("FUNCTION", "LOAD", functionTestLibrary))
	if v := e.Execute(cs, functionArgs("FUNCTION", "LIST", "LIBRARYNAME", "mylib", "WITHCODE")); len(v.Arr) != 1 {
		t.Fatalf("FUNCTION LIST = %+v", v)
	} else {
		lib := v.Arr[0]
		if got := functionMapValue(t, lib, "library_name"); string(got.Blob) != "mylib" {
			t.Fatalf("library_name = %+v", got)
		}
		if got := functionMapValue(t, lib, "library_code"); string(got.Blob) != functionTestLibrary {
			t.Fatalf("library_code differs")
		}
		functions := functionMapValue(t, lib, "functions")
		if len(functions.Arr) != 8 {
			t.Fatalf("function count = %d, want 8", len(functions.Arr))
		}
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "SHOW", "mylib")); v.Kind != resp.KindMap {
		t.Fatalf("FUNCTION SHOW = %+v", v)
	} else if got := functionMapValue(t, v, "sha256"); len(got.Blob) != 64 {
		t.Fatalf("sha256 = %+v", got)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "STATS")); v.Kind != resp.KindMap {
		t.Fatalf("FUNCTION STATS = %+v", v)
	} else {
		engines := functionMapValue(t, v, "engines")
		lua := functionMapValue(t, engines, "LUA")
		if got := functionMapValue(t, lua, "libraries_count"); got.Int != 1 {
			t.Fatalf("libraries_count = %+v", got)
		}
		if got := functionMapValue(t, lua, "functions_count"); got.Int != 8 {
			t.Fatalf("functions_count = %+v", got)
		}
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "DELETE", "mylib")); v.Str != "OK" {
		t.Fatalf("FUNCTION DELETE = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "answer", "0")); v.Str != "ERR Function not found" {
		t.Fatalf("FCALL after DELETE = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "DELETE", "mylib")); v.Str != "ERR Library not found" {
		t.Fatalf("second DELETE = %+v", v)
	}
}

func TestFunctionDumpRestore(t *testing.T) {
	e, cs := newScriptEngine(t)
	e.Execute(cs, functionArgs("FUNCTION", "LOAD", functionTestLibrary))
	dump := e.Execute(cs, functionArgs("FUNCTION", "DUMP"))
	if dump.Kind != resp.KindBlobString || len(dump.Blob) == 0 {
		t.Fatalf("FUNCTION DUMP = %+v", dump)
	}
	e.Execute(cs, functionArgs("FUNCTION", "FLUSH"))
	if v := e.Execute(cs, functionArgs("FCALL", "answer", "0")); v.Str != "ERR Function not found" {
		t.Fatalf("FCALL after FLUSH = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "RESTORE", string(dump.Blob))); v.Str != "OK" {
		t.Fatalf("FUNCTION RESTORE = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "answer", "0")); v.Int != 42 {
		t.Fatalf("FCALL after RESTORE = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "RESTORE", string(dump.Blob))); v.Kind != resp.KindError {
		t.Fatalf("RESTORE APPEND duplicate = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "RESTORE", string(dump.Blob), "REPLACE")); v.Str != "OK" {
		t.Fatalf("RESTORE REPLACE = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "RESTORE", string(dump.Blob), "FLUSH")); v.Str != "OK" {
		t.Fatalf("RESTORE FLUSH = %+v", v)
	}
}

func TestFunctionFileLifecycle(t *testing.T) {
	e, cs := newScriptEngine(t)
	dir1, dir2 := t.TempDir(), t.TempDir()
	e.Scripts.SetFunctionLibraryPath(strings.Join([]string{dir1, dir2}, string(os.PathListSeparator)))
	source := []byte("#!lua name=filelib\nredis.register_function('answer', function() return 42 end)\n")
	if err := os.WriteFile(filepath.Join(dir2, "answer.lua"), source, 0o644); err != nil {
		t.Fatal(err)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "LOAD", "answer.lua")); v.Str != "filelib" {
		t.Fatalf("file LOAD = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "answer", "0")); v.Int != 42 {
		t.Fatalf("file FCALL = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "DIFF", "filelib")); functionMapValue(t, v, "status").Str != "same" && string(functionMapValue(t, v, "status").Blob) != "same" {
		t.Fatalf("initial DIFF = %+v", v)
	}
	updated := []byte("#!lua name=filelib\nredis.register_function('answer', function() return 43 end)\n")
	if err := os.WriteFile(filepath.Join(dir2, "answer.lua"), updated, 0o644); err != nil {
		t.Fatal(err)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "DIFF", "filelib")); string(functionMapValue(t, v, "status").Blob) != "different" {
		t.Fatalf("changed DIFF = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "LOAD", "REPLACE", "answer.lua")); v.Str != "filelib" {
		t.Fatalf("file LOAD REPLACE = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FCALL", "answer", "0")); v.Int != 43 {
		t.Fatalf("updated FCALL = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "COMPARE", "filelib", "answer.lua")); string(functionMapValue(t, v, "status").Blob) != "same" {
		t.Fatalf("COMPARE = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "PATH")); len(v.Arr) != 2 {
		t.Fatalf("FUNCTION PATH = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "LOAD", "../answer.lua")); v.Kind != resp.KindError {
		t.Fatalf("traversal LOAD = %+v", v)
	}
}

func TestFunctionRejectsDuplicateNamesAcrossLibraries(t *testing.T) {
	e, cs := newScriptEngine(t)
	first := "#!lua name=one\nredis.register_function('shared', function() return 1 end)\n"
	second := "#!lua name=two\nredis.register_function('shared', function() return 2 end)\n"
	if v := e.Execute(cs, functionArgs("FUNCTION", "LOAD", first)); v.Kind == resp.KindError {
		t.Fatal(v.Str)
	}
	if v := e.Execute(cs, functionArgs("FUNCTION", "LOAD", second)); v.Kind != resp.KindError || !strings.Contains(v.Str, "shared") {
		t.Fatalf("duplicate function LOAD = %+v", v)
	}
}

func TestFunctionInsideMulti(t *testing.T) {
	e, cs := newScriptEngine(t)
	e.Execute(cs, functionArgs("FUNCTION", "LOAD", functionTestLibrary))
	e.Execute(cs, functionArgs("MULTI"))
	if v := e.Execute(cs, functionArgs("FCALL", "writer", "1", "txfn", "v")); v.Str != "QUEUED" {
		t.Fatalf("FCALL in MULTI = %+v", v)
	}
	v := e.Execute(cs, functionArgs("EXEC"))
	if len(v.Arr) != 1 || v.Arr[0].Str != "OK" {
		t.Fatalf("EXEC = %+v", v)
	}
	if v := e.Execute(cs, functionArgs("GET", "txfn")); string(v.Blob) != "v" {
		t.Fatalf("GET txfn = %+v", v)
	}
}
