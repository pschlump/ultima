package commands

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/pschlump/ultima/lib/resp"
	"github.com/pschlump/ultima/lib/scripting"
)

var functionHelpLines = []string{
	"FUNCTION <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
	"LOAD [REPLACE] [ORIGIN <path>] <library-source|relative-file>",
	"    Load a Lua library from inline source or from function-library-path.",
	"    ORIGIN is persistence metadata for replay; normal loads do not need it.",
	"DELETE <library-name>",
	"    Delete a library and all of its functions.",
	"FLUSH [ASYNC|SYNC]",
	"    Delete all loaded libraries.",
	"LIST [LIBRARYNAME <library-name>] [WITHCODE]",
	"    List loaded libraries and function metadata, optionally including source.",
	"SHOW <library-name>",
	"    Inspect one library's source, hash, origin, and functions.",
	"DIFF <library-name> [relative-file]",
	"    Compare loaded source with a file using SHA-256. COMPARE is an alias.",
	"PATH",
	"    List the configured function source search directories.",
	"DUMP",
	"    Serialize all loaded libraries.",
	"RESTORE <payload> [FLUSH|APPEND|REPLACE]",
	"    Restore a payload produced by FUNCTION DUMP.",
	"STATS",
	"    Show the running function and library/function counts.",
	"KILL",
	"    Kill the currently executing function.",
	"HELP",
	"    Print this help.",
}

func cmdFunction(e *Engine, cs *ConnState, args [][]byte) resp.Value {
	if e.Scripts == nil {
		return resp.Err("ERR scripting support is not enabled in this build")
	}
	sub := lowerASCII(args[1])
	switch sub {
	case "load":
		return functionLoad(e, args)
	case "delete":
		if len(args) != 3 {
			return errArity("function|delete")
		}
		if err := e.Scripts.DeleteLibrary(string(args[2])); err != nil {
			return resp.Err("ERR Library not found")
		}
		return replyOK
	case "flush":
		if len(args) > 3 || len(args) == 3 && lowerASCII(args[2]) != "sync" && lowerASCII(args[2]) != "async" {
			return errSyntax
		}
		e.Scripts.FlushLibraries()
		return replyOK
	case "list":
		return functionList(e, args)
	case "show":
		if len(args) != 3 {
			return errArity("function|show")
		}
		info, ok := e.Scripts.Library(string(args[2]))
		if !ok {
			return resp.Err("ERR Library not found")
		}
		return functionShow(info)
	case "diff", "compare":
		return functionDiff(e, args)
	case "path":
		if len(args) != 2 {
			return errArity("function|path")
		}
		paths := e.Scripts.FunctionSearchPaths()
		out := make([]resp.Value, 0, len(paths))
		for _, path := range paths {
			out = append(out, resp.BlobStr(path))
		}
		return resp.Arr(out...)
	case "dump":
		if len(args) != 2 {
			return errArity("function|dump")
		}
		payload, err := e.Scripts.DumpLibraries()
		if err != nil {
			return resp.Err("ERR " + err.Error())
		}
		return resp.BlobString(payload)
	case "restore":
		if len(args) < 3 || len(args) > 4 {
			return errArity("function|restore")
		}
		mode := "APPEND"
		if len(args) == 4 {
			mode = strings.ToUpper(string(args[3]))
		}
		if err := e.Scripts.RestoreLibraries(args[2], mode); err != nil {
			return functionError(err)
		}
		return replyOK
	case "stats":
		if len(args) != 2 {
			return errArity("function|stats")
		}
		running, libraries, functions := e.Scripts.FunctionStats()
		runningReply := resp.Null()
		if running != "" {
			runningReply = resp.Map(
				resp.BlobStr("name"), resp.BlobStr(running),
				resp.BlobStr("command"), resp.Arr(resp.BlobStr("FCALL"), resp.BlobStr(running)),
			)
		}
		return resp.Map(
			resp.BlobStr("running_script"), runningReply,
			resp.BlobStr("engines"), resp.Map(
				resp.BlobStr("LUA"), resp.Map(
					resp.BlobStr("libraries_count"), resp.Int(int64(libraries)),
					resp.BlobStr("functions_count"), resp.Int(int64(functions)),
				),
			),
		)
	case "kill":
		if len(args) != 2 {
			return errArity("function|kill")
		}
		switch e.Scripts.KillFunction() {
		case scripting.KillNotBusy:
			return resp.Err("NOTBUSY No scripts in execution right now.")
		case scripting.KillUnkillable:
			return resp.Err("UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command.")
		default:
			return replyOK
		}
	case "help":
		out := make([]resp.Value, 0, len(functionHelpLines))
		for _, line := range functionHelpLines {
			out = append(out, resp.Simple(line))
		}
		return resp.Arr(out...)
	default:
		return resp.Err(fmt.Sprintf("ERR unknown subcommand '%s'. Try FUNCTION HELP.", string(args[1])))
	}
}

func functionLoad(e *Engine, args [][]byte) resp.Value {
	replace := false
	sourceAt := 2
	origin := ""
	for sourceAt < len(args) {
		switch lowerASCII(args[sourceAt]) {
		case "replace":
			if replace {
				return errSyntax
			}
			replace = true
			sourceAt++
		case "origin":
			if origin != "" || sourceAt+1 >= len(args) {
				return errSyntax
			}
			origin = string(args[sourceAt+1])
			sourceAt += 2
		default:
			goto sourceReady
		}
	}
sourceReady:
	if len(args) != sourceAt+1 {
		return errArity("function|load")
	}
	raw := args[sourceAt]
	var err error
	if !bytes.HasPrefix(raw, []byte("#!")) {
		origin, raw, err = e.Scripts.ReadFunctionFile(string(raw))
		if err != nil {
			return resp.Err("ERR " + err.Error())
		}
	}
	info, err := e.Scripts.LoadLibrary(raw, origin, replace)
	if err != nil {
		return functionError(err)
	}
	return resp.Simple(info.Name)
}

func functionError(err error) resp.Value {
	switch {
	case errors.Is(err, scripting.ErrLibraryExists):
		return resp.Err("ERR Library already exists")
	case errors.Is(err, scripting.ErrLibraryNotFound):
		return resp.Err("ERR Library not found")
	case errors.Is(err, scripting.ErrFunctionNotFound):
		return resp.Err("ERR Function not found")
	case errors.Is(err, scripting.ErrFunctionWriteFlag):
		return resp.Err("ERR Can not execute a script with write flag using *_ro command.")
	case errors.Is(err, scripting.ErrInvalidRestoreMode):
		return errSyntax
	default:
		return resp.Err("ERR Error registering functions: " + err.Error())
	}
}

func functionList(e *Engine, args [][]byte) resp.Value {
	filter := ""
	withCode := false
	for i := 2; i < len(args); i++ {
		switch lowerASCII(args[i]) {
		case "libraryname":
			if i+1 >= len(args) || filter != "" {
				return errSyntax
			}
			i++
			filter = string(args[i])
		case "withcode":
			if withCode {
				return errSyntax
			}
			withCode = true
		default:
			return errSyntax
		}
	}
	infos := e.Scripts.Libraries(filter)
	out := make([]resp.Value, 0, len(infos))
	for _, info := range infos {
		out = append(out, functionLibraryReply(info, withCode))
	}
	return resp.Arr(out...)
}

func functionLibraryReply(info scripting.LibraryInfo, withCode bool) resp.Value {
	pairs := []resp.Value{
		resp.BlobStr("library_name"), resp.BlobStr(info.Name),
		resp.BlobStr("engine"), resp.BlobStr("LUA"),
		resp.BlobStr("functions"), functionMetadataReply(info.Functions),
	}
	if withCode {
		pairs = append(pairs, resp.BlobStr("library_code"), resp.BlobStr(info.Source))
	}
	return resp.Map(pairs...)
}

func functionMetadataReply(functions []scripting.RegisteredFunction) resp.Value {
	out := make([]resp.Value, 0, len(functions))
	for _, fn := range functions {
		description := resp.Null()
		if fn.Description != "" {
			description = resp.BlobStr(fn.Description)
		}
		flags := make([]resp.Value, 0, len(fn.Flags))
		for _, flag := range fn.Flags {
			flags = append(flags, resp.BlobStr(flag))
		}
		out = append(out, resp.Map(
			resp.BlobStr("name"), resp.BlobStr(fn.Name),
			resp.BlobStr("description"), description,
			resp.BlobStr("flags"), resp.Arr(flags...),
		))
	}
	return resp.Arr(out...)
}

func functionShow(info scripting.LibraryInfo) resp.Value {
	origin := resp.Null()
	if info.Origin != "" {
		origin = resp.BlobStr(info.Origin)
	}
	return resp.Map(
		resp.BlobStr("library_name"), resp.BlobStr(info.Name),
		resp.BlobStr("engine"), resp.BlobStr("LUA"),
		resp.BlobStr("library_code"), resp.BlobStr(info.Source),
		resp.BlobStr("sha256"), resp.BlobStr(info.SHA256),
		resp.BlobStr("origin"), origin,
		resp.BlobStr("functions"), functionMetadataReply(info.Functions),
	)
}

func functionDiff(e *Engine, args [][]byte) resp.Value {
	if len(args) < 3 || len(args) > 4 {
		return errArity("function|diff")
	}
	info, ok := e.Scripts.Library(string(args[2]))
	if !ok {
		return resp.Err("ERR Library not found")
	}
	path := info.Origin
	var raw []byte
	var err error
	if len(args) == 4 {
		path, raw, err = e.Scripts.ReadFunctionFile(string(args[3]))
	} else if path != "" {
		raw, err = os.ReadFile(path)
	} else {
		return resp.Err("ERR Library has no file source; specify a file to compare")
	}
	if err != nil {
		return resp.Err("ERR " + err.Error())
	}
	sum := sha256.Sum256(raw)
	fileHash := hex.EncodeToString(sum[:])
	status := "different"
	if fileHash == info.SHA256 {
		status = "same"
	}
	return resp.Map(
		resp.BlobStr("library_name"), resp.BlobStr(info.Name),
		resp.BlobStr("status"), resp.BlobStr(status),
		resp.BlobStr("loaded_sha256"), resp.BlobStr(info.SHA256),
		resp.BlobStr("file_sha256"), resp.BlobStr(fileHash),
		resp.BlobStr("path"), resp.BlobStr(path),
	)
}

func cmdFCall(e *Engine, cs *ConnState, args [][]byte) resp.Value {
	return fcallImpl(e, cs, args, false)
}

func cmdFCallRO(e *Engine, cs *ConnState, args [][]byte) resp.Value {
	return fcallImpl(e, cs, args, true)
}

func fcallImpl(e *Engine, cs *ConnState, args [][]byte, ro bool) resp.Value {
	if e.Scripts == nil {
		return resp.Err("ERR scripting support is not enabled in this build")
	}
	numkeys, ok := parseIntStrict(args[2])
	if !ok {
		return errNotInt
	}
	if numkeys < 0 {
		return resp.Err("ERR Number of keys can't be negative")
	}
	if numkeys > int64(len(args)-3) {
		return resp.Err("ERR Number of keys can't be greater than number of args")
	}
	keys := make([]string, 0, numkeys)
	for _, key := range args[3 : 3+numkeys] {
		keys = append(keys, string(key))
	}
	argv := make([]string, 0, len(args)-3-int(numkeys))
	for _, arg := range args[3+numkeys:] {
		argv = append(argv, string(arg))
	}

	paused := cs.tok == 0
	var resume func()
	if paused {
		var tok uint64
		tok, resume = e.Shards.PauseAll()
		cs.tok = tok
	}
	cs.inExec = true
	defer func() {
		cs.inExec = false
		if paused {
			cs.tok = 0
			resume()
		}
	}()
	call := func(cargv []string, readOnly, allowOOM bool) (resp.Value, bool) {
		return e.runScriptCommandOptions(cs, cargv, readOnly, allowOOM)
	}
	res, respVer, err := e.Scripts.CallFunction(context.Background(), string(args[1]), keys, argv, ro, call)
	if err != nil {
		if errors.Is(err, scripting.ErrFunctionNotFound) || errors.Is(err, scripting.ErrFunctionWriteFlag) {
			return functionError(err)
		}
		return e.Scripts.FunctionRunErrorReply(string(args[1]), err)
	}
	return scripting.ToReply(res, respVer)
}
