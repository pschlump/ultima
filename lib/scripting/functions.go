package scripting

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/pschlump/gopher-lua/host"
	"github.com/pschlump/ultima/lib/resp"
)

var (
	ErrLibraryExists      = errors.New("library already exists")
	ErrLibraryNotFound    = errors.New("library not found")
	ErrFunctionNotFound   = errors.New("function not found")
	ErrFunctionExists     = errors.New("function already exists")
	ErrFunctionWriteFlag  = errors.New("function has write flag")
	ErrInvalidRestoreMode = errors.New("invalid restore mode")
)

// RegisteredFunction is the client-visible metadata for one callback.
type RegisteredFunction struct {
	Name        string
	Description string
	Flags       []string
}

// LibraryInfo is one loaded library and its immutable source metadata.
type LibraryInfo struct {
	Name      string
	Source    string
	Origin    string
	SHA256    string
	Functions []RegisteredFunction
}

// LibrarySnapshot is the portable source form used by snapshots and AOF
// rewrites. Origin is informational only; loading never depends on it.
type LibrarySnapshot struct {
	Name   string `json:"name"`
	Source string `json:"source"`
	Origin string `json:"origin,omitempty"`
}

type functionLibrary struct {
	info LibraryInfo
	lib  *host.Library
}

// FunctionCallPath is the FCALL variant of CallPath. The registered flags
// determine read-only and OOM behavior for every inner command.
type FunctionCallPath func(argv []string, readOnly, allowOOM bool) (reply resp.Value, wrote bool)

// SetFunctionLibraryPath updates the OS-path-list used to resolve source
// files. It affects subsequent file loads and DIFF operations.
func (m *Manager) SetFunctionLibraryPath(path string) { m.functionPath.Store(path) }

// FunctionLibraryPath returns the configured OS-path-list.
func (m *Manager) FunctionLibraryPath() string {
	if v := m.functionPath.Load(); v != nil {
		return v.(string)
	}
	return ""
}

// FunctionSearchPaths returns the configured directories in search order.
func (m *Manager) FunctionSearchPaths() []string {
	parts := filepath.SplitList(m.FunctionLibraryPath())
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// ReadFunctionFile resolves ref through function_library_path. Relative
// subdirectories are allowed, but absolute paths and traversal outside a
// configured root are rejected. The returned origin is absolute.
func (m *Manager) ReadFunctionFile(ref string) (origin string, source []byte, err error) {
	clean, err := cleanFunctionReference(ref)
	if err != nil {
		return "", nil, err
	}
	for _, root := range m.FunctionSearchPaths() {
		rootAbs, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		candidate := filepath.Join(rootAbs, clean)
		raw, err := os.ReadFile(candidate)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", nil, fmt.Errorf("read function library %q: %w", candidate, err)
		}
		realRoot, err := filepath.EvalSymlinks(rootAbs)
		if err != nil {
			return "", nil, fmt.Errorf("resolve function library root %q: %w", rootAbs, err)
		}
		realFile, err := filepath.EvalSymlinks(candidate)
		if err != nil {
			return "", nil, fmt.Errorf("resolve function library %q: %w", candidate, err)
		}
		if !pathWithin(realRoot, realFile) {
			return "", nil, fmt.Errorf("function library %q resolves outside function_library_path", ref)
		}
		return realFile, raw, nil
	}
	return "", nil, fmt.Errorf("function library file %q not found in function_library_path", ref)
}

func cleanFunctionReference(ref string) (string, error) {
	if ref == "" || filepath.IsAbs(ref) {
		return "", fmt.Errorf("function library file must be a relative path")
	}
	clean := filepath.Clean(ref)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("function library file %q is outside function_library_path", ref)
	}
	return clean, nil
}

func pathWithin(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// LoadLibrary validates and installs source. Source beginning with #! is
// inline code; any other source argument is resolved as a file by the caller.
func (m *Manager) LoadLibrary(source []byte, origin string, replace bool) (LibraryInfo, error) {
	if m.libraryExists(sourceName(source)) && !replace {
		return LibraryInfo{}, ErrLibraryExists
	}
	lib, err := m.buildLibrary(source, origin)
	if err != nil {
		return LibraryInfo{}, err
	}
	m.functionsMu.Lock()
	if _, exists := m.functions[lib.info.Name]; exists && !replace {
		m.functionsMu.Unlock()
		_ = lib.lib.Close()
		return LibraryInfo{}, ErrLibraryExists
	}
	for otherName, other := range m.functions {
		if otherName == lib.info.Name {
			continue
		}
		for _, fn := range lib.info.Functions {
			for _, existing := range other.info.Functions {
				if fn.Name == existing.Name {
					m.functionsMu.Unlock()
					_ = lib.lib.Close()
					return LibraryInfo{}, fmt.Errorf("%w: %s", ErrFunctionExists, fn.Name)
				}
			}
		}
	}
	old := m.functions[lib.info.Name]
	m.functions[lib.info.Name] = lib
	m.functionsMu.Unlock()
	if old != nil {
		_ = old.lib.Close()
	}
	return cloneLibraryInfo(lib.info), nil
}

func sourceName(source []byte) string {
	name, _, err := parseLibraryMetadata(source)
	if err != nil {
		return ""
	}
	return name
}

func (m *Manager) libraryExists(name string) bool {
	if name == "" {
		return false
	}
	m.functionsMu.RLock()
	_, ok := m.functions[name]
	m.functionsMu.RUnlock()
	return ok
}

func parseLibraryMetadata(source []byte) (name, body string, err error) {
	text := string(source)
	line := text
	rest := ""
	if i := strings.IndexByte(text, '\n'); i >= 0 {
		line, rest = text[:i], text[i:]
	} else {
		rest = "\n"
	}
	fields := strings.Fields(strings.TrimSuffix(line, "\r"))
	if len(fields) != 2 || fields[0] != "#!lua" || !strings.HasPrefix(fields[1], "name=") {
		return "", "", errors.New("missing or invalid library metadata; expected #!lua name=<library>")
	}
	name = strings.TrimPrefix(fields[1], "name=")
	if !validLibraryName(name) {
		return "", "", fmt.Errorf("invalid library name %q", name)
	}
	return name, rest, nil
}

func validLibraryName(name string) bool {
	if name == "" || len(name) > 128 {
		return false
	}
	for i, r := range name {
		if r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || i > 0 && r >= '0' && r <= '9' {
			continue
		}
		return false
	}
	return true
}

func (m *Manager) buildLibrary(source []byte, origin string) (*functionLibrary, error) {
	name, body, err := parseLibraryMetadata(source)
	if err != nil {
		return nil, err
	}
	script, err := m.eng.Compile([]byte(body), "=user_function")
	if err != nil {
		return nil, err
	}
	vm, err := m.eng.NewVM()
	if err != nil {
		return nil, err
	}
	opt := m.nextRunOptions()
	lib, err := host.LoadLibrary(context.Background(), vm, script, opt)
	if err != nil {
		_ = vm.Close()
		return nil, err
	}
	registered := lib.Functions()
	info := LibraryInfo{
		Name:   name,
		Source: string(source),
		Origin: origin,
		SHA256: hashLibrarySource(source),
	}
	for _, fn := range registered {
		for _, flag := range fn.Flags {
			switch flag {
			case "no-writes", "allow-oom", "allow-stale", "no-cluster", "allow-cross-slot-keys":
			default:
				_ = lib.Close()
				return nil, fmt.Errorf("unsupported function flag %q", flag)
			}
		}
		info.Functions = append(info.Functions, RegisteredFunction{
			Name: fn.Name, Description: fn.Description, Flags: append([]string(nil), fn.Flags...),
		})
	}
	return &functionLibrary{info: info, lib: lib}, nil
}

func hashLibrarySource(source []byte) string {
	sum := sha256.Sum256(source)
	return hex.EncodeToString(sum[:])
}

func cloneLibraryInfo(in LibraryInfo) LibraryInfo {
	out := in
	out.Functions = make([]RegisteredFunction, len(in.Functions))
	for i, fn := range in.Functions {
		fn.Flags = append([]string(nil), fn.Flags...)
		out.Functions[i] = fn
	}
	return out
}

// Libraries returns loaded libraries in name order, optionally filtered to
// one exact library name.
func (m *Manager) Libraries(filter string) []LibraryInfo {
	m.functionsMu.RLock()
	out := make([]LibraryInfo, 0, len(m.functions))
	for name, lib := range m.functions {
		if filter == "" || filter == name {
			out = append(out, cloneLibraryInfo(lib.info))
		}
	}
	m.functionsMu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Library returns one loaded library's source and callback metadata.
func (m *Manager) Library(name string) (LibraryInfo, bool) {
	m.functionsMu.RLock()
	lib, ok := m.functions[name]
	if !ok {
		m.functionsMu.RUnlock()
		return LibraryInfo{}, false
	}
	info := cloneLibraryInfo(lib.info)
	m.functionsMu.RUnlock()
	return info, true
}

// DeleteLibrary removes a library and all functions registered by it.
func (m *Manager) DeleteLibrary(name string) error {
	m.functionsMu.Lock()
	lib := m.functions[name]
	if lib != nil {
		delete(m.functions, name)
	}
	m.functionsMu.Unlock()
	if lib == nil {
		return ErrLibraryNotFound
	}
	return lib.lib.Close()
}

// FlushLibraries removes every loaded library.
func (m *Manager) FlushLibraries() {
	m.functionsMu.Lock()
	libs := m.functions
	m.functions = map[string]*functionLibrary{}
	m.functionsMu.Unlock()
	for _, lib := range libs {
		_ = lib.lib.Close()
	}
}

// LibrarySnapshots returns the portable source form in stable name order.
func (m *Manager) LibrarySnapshots() []LibrarySnapshot {
	infos := m.Libraries("")
	out := make([]LibrarySnapshot, 0, len(infos))
	for _, info := range infos {
		out = append(out, LibrarySnapshot{Name: info.Name, Source: info.Source, Origin: info.Origin})
	}
	return out
}

type functionDump struct {
	Format    string            `json:"format"`
	Libraries []LibrarySnapshot `json:"libraries"`
}

const functionDumpFormat = "ultima-functions-v1"

// DumpLibraries serializes all loaded source for FUNCTION DUMP.
func (m *Manager) DumpLibraries() ([]byte, error) {
	return json.Marshal(functionDump{Format: functionDumpFormat, Libraries: m.LibrarySnapshots()})
}

// RestoreLibraries validates a FUNCTION DUMP payload and atomically applies
// it using mode APPEND, REPLACE, or FLUSH.
func (m *Manager) RestoreLibraries(payload []byte, mode string) error {
	var dump functionDump
	if err := json.Unmarshal(payload, &dump); err != nil {
		return fmt.Errorf("invalid function dump: %w", err)
	}
	if dump.Format != functionDumpFormat {
		return fmt.Errorf("unsupported function dump format %q", dump.Format)
	}
	mode = strings.ToUpper(mode)
	if mode == "" {
		mode = "APPEND"
	}
	if mode != "APPEND" && mode != "REPLACE" && mode != "FLUSH" {
		return ErrInvalidRestoreMode
	}
	return m.restoreSnapshots(dump.Libraries, mode)
}

// RestoreSnapshotLibraries installs the library section of a snapshot.
func (m *Manager) RestoreSnapshotLibraries(libs []LibrarySnapshot) error {
	return m.restoreSnapshots(libs, "FLUSH")
}

func (m *Manager) restoreSnapshots(snapshots []LibrarySnapshot, mode string) error {
	seen := map[string]bool{}
	for _, snap := range snapshots {
		name, _, err := parseLibraryMetadata([]byte(snap.Source))
		if err != nil {
			return err
		}
		if name != snap.Name {
			return fmt.Errorf("function dump library name %q does not match metadata %q", snap.Name, name)
		}
		if seen[name] {
			return fmt.Errorf("function dump contains duplicate library %q", name)
		}
		seen[name] = true
	}
	if mode == "APPEND" {
		m.functionsMu.RLock()
		for name := range seen {
			if _, exists := m.functions[name]; exists {
				m.functionsMu.RUnlock()
				return ErrLibraryExists
			}
		}
		m.functionsMu.RUnlock()
	}
	built := make([]*functionLibrary, 0, len(snapshots))
	for _, snap := range snapshots {
		lib, err := m.buildLibrary([]byte(snap.Source), snap.Origin)
		if err != nil {
			for _, other := range built {
				_ = other.lib.Close()
			}
			return err
		}
		built = append(built, lib)
	}

	m.functionsMu.Lock()
	if mode == "APPEND" {
		for _, lib := range built {
			if _, exists := m.functions[lib.info.Name]; exists {
				m.functionsMu.Unlock()
				for _, other := range built {
					_ = other.lib.Close()
				}
				return ErrLibraryExists
			}
		}
	}
	owners := map[string]string{}
	if mode != "FLUSH" {
		for libraryName, existing := range m.functions {
			for _, fn := range existing.info.Functions {
				owners[fn.Name] = libraryName
			}
		}
	}
	for _, candidate := range built {
		for _, fn := range candidate.info.Functions {
			if owner, exists := owners[fn.Name]; exists && (mode == "APPEND" || owner != candidate.info.Name) {
				m.functionsMu.Unlock()
				for _, other := range built {
					_ = other.lib.Close()
				}
				return fmt.Errorf("%w: %s", ErrFunctionExists, fn.Name)
			}
			owners[fn.Name] = candidate.info.Name
		}
	}
	next := map[string]*functionLibrary{}
	if mode != "FLUSH" {
		for name, lib := range m.functions {
			next[name] = lib
		}
	}
	removed := map[string]*functionLibrary{}
	if mode == "FLUSH" {
		removed = m.functions
	} else {
		for _, lib := range built {
			if old := next[lib.info.Name]; old != nil {
				removed[lib.info.Name] = old
			}
		}
	}
	for _, lib := range built {
		next[lib.info.Name] = lib
	}
	m.functions = next
	m.functionsMu.Unlock()
	for _, lib := range removed {
		_ = lib.lib.Close()
	}
	return nil
}

// CallFunction invokes name with Redis's no-writes and allow-oom flags
// enforced for the whole callback. The library read lock keeps its VM alive
// until the call completes.
func (m *Manager) CallFunction(ctx context.Context, name string, keys, argv []string, ro bool, call FunctionCallPath) (host.Result, int, error) {
	m.functionsMu.RLock()
	defer m.functionsMu.RUnlock()
	var selected *functionLibrary
	var fn RegisteredFunction
	for _, lib := range m.functions {
		for _, candidate := range lib.info.Functions {
			if candidate.Name == name {
				selected, fn = lib, candidate
				break
			}
		}
		if selected != nil {
			break
		}
	}
	if selected == nil {
		return host.Result{}, 0, ErrFunctionNotFound
	}
	noWrites, allowOOM := functionHasFlag(fn, "no-writes"), functionHasFlag(fn, "allow-oom")
	if ro && !noWrites {
		return host.Result{}, 0, ErrFunctionWriteFlag
	}
	readOnly := ro || noWrites
	r := &run{
		vm: selected.lib.VM(), sha: name, ro: readOnly, functionCall: call,
		functionName: name, allowOOM: allowOOM, start: time.Now(), respVer: 2,
	}
	m.runMu.Lock()
	m.runs[r.vm] = r
	m.runMu.Unlock()
	defer func() {
		m.runMu.Lock()
		delete(m.runs, r.vm)
		m.runMu.Unlock()
	}()
	res, err := selected.lib.Call(ctx, name, keys, argv, m.nextRunOptions())
	if err != nil {
		return res, r.respVer, normalizeRunError(r, err)
	}
	return res, r.respVer, nil
}

func functionHasFlag(fn RegisteredFunction, flag string) bool {
	for _, candidate := range fn.Flags {
		if candidate == flag {
			return true
		}
	}
	return false
}

func (m *Manager) nextRunOptions() host.RunOptions {
	opt := host.RunOptions{}
	if d := m.hardDeadlineMs.Load(); d > 0 {
		opt.Deadline = time.Duration(d) * time.Millisecond
	}
	seq := m.runSeq.Add(1)
	opt.Seed = m.rngSeed.Load() + int64(seq*0x9E3779B97F4A7C15)
	return opt
}

// FunctionStats reports the running function and loaded library counts.
func (m *Manager) FunctionStats() (running string, libraries, functions int) {
	m.runMu.Lock()
	for _, r := range m.runs {
		if r.functionName != "" {
			running = r.functionName
			break
		}
	}
	m.runMu.Unlock()
	for _, lib := range m.Libraries("") {
		libraries++
		functions += len(lib.Functions)
	}
	return running, libraries, functions
}

// closeLibraries is called during Manager.Close.
func (m *Manager) closeLibraries() {
	m.functionsMu.Lock()
	libs := m.functions
	m.functions = map[string]*functionLibrary{}
	m.functionsMu.Unlock()
	for _, lib := range libs {
		_ = lib.lib.Close()
	}
}
