package readline

import (
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRace(t *testing.T) {
	rl, err := NewFromConfig(&Config{})
	if err != nil {
		t.Fatal(err)
		return
	}

	go func() {
		for range time.Tick(time.Millisecond) {
			rl.SetPrompt("hello")
		}
	}()

	go func() {
		time.Sleep(100 * time.Millisecond)
		rl.Close()
	}()

	rl.Readline()
}

// threadSafeBuffer collects the terminal output across goroutines.
type threadSafeBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *threadSafeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *threadSafeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// hintTestConfig returns a Config driving a fake interactive terminal:
// fixed 40x10 size, keystrokes from a pipe, no-op raw-mode handling.
func hintTestConfig(out io.Writer, in io.Reader, hint func(line []rune, pos int) string) *Config {
	return &Config{
		Prompt:                 "> ",
		Stdin:                  in,
		Stdout:                 out,
		Stderr:                 out,
		FuncIsTerminal:         func() bool { return true },
		FuncMakeRaw:            func() error { return nil },
		FuncExitRaw:            func() error { return nil },
		FuncGetSize:            func() (int, int) { return 40, 10 },
		FuncOnWidthChanged:     func(func()) {},
		HistoryLimit:           -1,
		DisableAutoSaveHistory: true,
		FuncHint:               hint,
	}
}

// runHintSession boots a readline instance on the config and feeds it the
// given keystrokes (after the CPR response for the initial cursor query).
func runHintSession(t *testing.T, cfg *Config, keys string) string {
	t.Helper()
	stdinR, stdinW := io.Pipe()
	cfg.Stdin = stdinR
	rl, err := NewFromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	type readResult struct {
		line string
		err  error
	}
	res := make(chan readResult, 1)
	go func() {
		line, err := rl.Readline()
		res <- readResult{line, err}
	}()
	if _, err := stdinW.Write([]byte("\x1b[1;1R" + keys)); err != nil {
		t.Fatal(err)
	}
	r := <-res
	if r.err != nil {
		t.Fatalf("Readline: %v", r.err)
	}
	_ = stdinW.Close()
	_ = rl.Close()
	return r.line
}

func TestHint(t *testing.T) {
	out := &threadSafeBuffer{}
	cfg := hintTestConfig(out, nil, func(line []rune, pos int) string {
		return strings.Repeat("x", 50)
	})
	if line := runHintSession(t, cfg, "hi \r"); line != "hi " {
		t.Fatalf("unexpected line %q", line)
	}
	got := out.String()
	// "> " + "hi " leaves 35 of 40 columns: the hint is truncated to fit
	want := "\x1b[0;90;49m" + strings.Repeat("x", 35) + "\x1b[0m"
	if !strings.Contains(got, want) {
		t.Fatalf("expected truncated hint %q in output %q", want, got)
	}
	// the cursor is repositioned after the buffer (column 6), before the hint
	if !strings.Contains(got, "\x1b[6G") {
		t.Fatalf("expected cursor repositioning to column 6 in output %q", got)
	}
	// submitting the line redraws it without a hint
	if !strings.HasSuffix(got, "\x1b[1G\x1b[J> \x1b[0Khi \n") {
		t.Fatalf("expected hint-free submit redraw at end of %q", got)
	}
}

func TestHintEmpty(t *testing.T) {
	out := &threadSafeBuffer{}
	cfg := hintTestConfig(out, nil, func(line []rune, pos int) string {
		return ""
	})
	runHintSession(t, cfg, "hi\r")
	if strings.Contains(out.String(), "\x1b[0;90;49m") {
		t.Fatalf("unexpected hint in output %q", out.String())
	}
}

func TestParseCPRResponse(t *testing.T) {
	badResponses := []string{
		"",
		";",
		"\x00",
		"\x00;",
		";\x00",
		"x",
		"1;a",
		"a;1",
		"a;1;",
		"1;1;",
		"1;1;1",
	}
	for _, response := range badResponses {
		if _, err := parseCPRResponse([]byte(response)); err == nil {
			t.Fatalf("expected parsing of `%s` to fail, but did not", response)
		}
	}

	goodResponses := []struct {
		input  string
		output cursorPosition
	}{
		{"1;2", cursorPosition{1, 2}},
		{"0;2", cursorPosition{0, 2}},
		{"0;0", cursorPosition{0, 0}},
		{"48378;9999999", cursorPosition{48378, 9999999}},
	}

	for _, response := range goodResponses {
		got, err := parseCPRResponse([]byte(response.input))
		if err != nil {
			t.Fatalf("could not parse `%s`: %v", response.input, err)
		}
		if got != response.output {
			t.Fatalf("expected %s to parse to %#v, got %#v", response.input, response.output, got)
		}
	}
}
