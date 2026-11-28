// redis-cli-style argument hints for the readline REPLs (§6.4): the
// vendored readline fork (third_party/readline) calls cmdHint on every
// redraw and renders its answer after the end of the line in a dimmed
// style, truncated to the terminal width. Semantics follow redis-cli
// 7.2.7, the compat target (probed against the real redis-cli):
//   - no hint until the command word is complete (followed by space);
//   - complete space-terminated words consume syntax arguments, and the
//     hint shows the remaining ones;
//   - a word still being typed does not consume, and the hint then gets a
//     leading space (it continues the word in progress);
//   - a just-completed word matching the token of an option group with a
//     value (e.g. "EX" of "[EX seconds|PX milliseconds|...]") descends
//     into that group and hints the value ("seconds").
//
// The data is the same generated syntax table that backs `help`
// (cmdhelp_data.go). Quoting is not interpreted — whitespace splits
// words, so a quoted argument containing spaces counts as two.

package ultima

import "strings"

// cmdHint returns the argument hint for the current input line ("" shows
// no hint). The cursor position is unused: like redis-cli, the hint is
// derived from the whole line and displayed after its end.
func cmdHint(line []rune, _ int) string {
	s := string(line)
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return ""
	}
	midWord := !endsWithSpace(s)
	if len(fields) == 1 && midWord {
		return "" // the command word itself is still being typed
	}
	verb := strings.ToLower(fields[0])
	// client-side verbs (handled in the REPL, never sent to the server)
	switch verb {
	case "help":
		return clientVerbHint("command | @group", fields, midWord)
	case `\mode`:
		return clientVerbHint("vi | emacs", fields, midWord)
	case "exit", "quit":
		return ""
	}
	e := cmdHelpLookup(verb)
	if e == nil {
		return ""
	}
	args := syntaxArgs(e.Syntax)
	consumed := len(fields) - 1
	if midWord {
		consumed--
	}
	hint := remainingArgs(args, consumed, fields[len(fields)-1], midWord)
	if midWord && hint != "" {
		return " " + hint
	}
	return hint
}

// clientVerbHint hints a client-side verb's single argument: the hint
// while the argument is being typed, none once it is complete.
func clientVerbHint(hint string, fields []string, midWord bool) string {
	consumed := len(fields) - 1
	if midWord {
		consumed--
	}
	if consumed > 0 {
		return ""
	}
	if midWord {
		return " " + hint
	}
	return hint
}

// remainingArgs renders the hint for the syntax chunks after consumed
// complete words. When a word was just completed (not midWord) and the
// chunk at its position is an option group whose token it matches, the
// group's value is hinted instead (redis-cli's oneof descent).
func remainingArgs(args []string, consumed int, last string, midWord bool) string {
	if !midWord && consumed >= 1 && consumed <= len(args) {
		if group := args[consumed-1]; strings.HasPrefix(group, "[") {
			if rest := groupValueAfter(group, last); rest != "" {
				return rest
			}
		}
	}
	if consumed >= len(args) {
		return ""
	}
	// compact " | " to "|" inside groups, the way redis-cli renders hints
	return strings.ReplaceAll(strings.Join(args[consumed:], " "), " | ", "|")
}

// groupValueAfter looks for the alternative "token value ..." inside a
// bracket group ("[EX seconds|PX milliseconds|PERSIST]") whose token
// equals word (case-insensitive) and returns the rest of that
// alternative ("seconds"); "" when there is no such alternative or it
// carries no value.
func groupValueAfter(group, word string) string {
	inner := strings.TrimSuffix(strings.TrimPrefix(group, "["), "]")
	for _, alt := range strings.Split(inner, "|") {
		parts := strings.Fields(strings.TrimSpace(alt))
		if len(parts) >= 2 && strings.EqualFold(parts[0], word) {
			return strings.Join(parts[1:], " ")
		}
	}
	return ""
}

// syntaxArgs splits a Syntax string ("SET key value [NX | XX]") into its
// top-level argument chunks, bracket groups kept together and the
// command name dropped: ["key", "value", "[NX | XX]"].
func syntaxArgs(syntax string) []string {
	var args []string
	var cur strings.Builder
	depth := 0
	flush := func() {
		if cur.Len() > 0 {
			args = append(args, cur.String())
			cur.Reset()
		}
	}
	for _, r := range syntax {
		switch {
		case r == '[':
			depth++
			cur.WriteRune(r)
		case r == ']':
			if depth > 0 {
				depth--
			}
			cur.WriteRune(r)
		case (r == ' ' || r == '\t') && depth == 0:
			flush()
		default:
			cur.WriteRune(r)
		}
	}
	flush()
	if len(args) > 0 {
		return args[1:] // drop the command name
	}
	return nil
}

// endsWithSpace reports whether s ends on a word boundary.
func endsWithSpace(s string) bool {
	return s != "" && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t')
}
