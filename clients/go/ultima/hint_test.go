package ultima

import "testing"

// The cmdHint expectations for SET/GETEX were probed against the real
// redis-cli 7.2.7 (the compat target) and match its hint strings modulo
// the syntax-table source (ours is the same Redis 7.2.7 metadata that
// backs `help`).
func TestCmdHint(t *testing.T) {
	cases := []struct {
		line string
		want string
	}{
		// no hint until the command word is complete
		{"", ""},
		{"S", ""},
		{"SET", ""},
		{"set", ""},
		{"SETX", ""},
		// positional consumption of the remaining arguments
		{"SET ", "key value [NX|XX] [GET] [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|KEEPTTL]"},
		{"set ", "key value [NX|XX] [GET] [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|KEEPTTL]"},
		{"SET m", " key value [NX|XX] [GET] [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|KEEPTTL]"},
		{"SET mykey ", "value [NX|XX] [GET] [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|KEEPTTL]"},
		{"SET mykey v1 ", "[NX|XX] [GET] [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|KEEPTTL]"},
		{"SET mykey v1 NX ", "[GET] [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|KEEPTTL]"},
		{"SET\tmykey\t", "value [NX|XX] [GET] [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|KEEPTTL]"},
		// descent into an option group's value, and its exhaustion
		{"GETEX ", "key [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|PERSIST]"},
		{"GETEX k E", " [EX seconds|PX milliseconds|EXAT unix-time-seconds|PXAT unix-time-milliseconds|PERSIST]"},
		{"GETEX k EX ", "seconds"},
		{"GETEX k ex ", "seconds"},
		{"GETEX k PX ", "milliseconds"},
		{"GETEX k PERSIST ", ""},
		{"GETEX k EX 100 ", ""},
		{"SCAN 0 MATCH ", "pattern"},
		{"SCAN 0 ", "[MATCH pattern] [COUNT count] [TYPE type]"},
		{"EXPIRE k 100 NX ", ""},
		{"LPOS k e RANK ", "rank"},
		// unknown commands, containers without inline syntax, exhaustion
		{"FOO ", ""},
		{"FOO b", ""},
		{"CLIENT ", ""},
		{"GETEX k EX 100 garbage more ", ""},
		// client-side verbs
		{"help ", "command | @group"},
		{"help", ""},
		{"help se", " command | @group"},
		{"help set ", ""},
		{`\mode `, "vi | emacs"},
		{`\mode vi `, ""},
		{"exit ", ""},
		{"quit ", ""},
	}
	for _, c := range cases {
		if got := cmdHint([]rune(c.line), len(c.line)); got != c.want {
			t.Errorf("cmdHint(%q) = %q, want %q", c.line, got, c.want)
		}
	}
}
