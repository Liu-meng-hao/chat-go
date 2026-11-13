package chat

import "testing"

func TestParse(t *testing.T) {
	cases := []struct {
		line  string
		want  string
		isCmd bool
		args  []string
	}{
		{"/help", "help", true, []string{}},
		{"/TOP 3", "top", true, []string{"3"}},
		{"/top 3", "top", true, []string{"3"}},
		{"/nick 小明", "nick", true, []string{"小明"}},
		{"/quit", "quit", true, []string{}},
		{"/unknown x", "unknown", true, []string{"unknown", "x"}},
		{"//not-a-command", "", false, nil},
		{"/", "", false, nil},
		{"hello", "", false, nil},
	}
	for _, tc := range cases {
		cmd, isCmd := Parse(tc.line)
		if isCmd != tc.isCmd {
			t.Fatalf("%q: 命令判定期望 %v 实际 %v", tc.line, tc.isCmd, isCmd)
		}
		if !isCmd {
			continue
		}
		if cmd.Name != tc.want {
			t.Errorf("%q: 命令名期望 %q 实际 %q", tc.line, tc.want, cmd.Name)
		}
		if len(cmd.Args) != len(tc.args) {
			t.Errorf("%q: 参数数量期望 %d 实际 %d", tc.line, len(tc.args), len(cmd.Args))
			continue
		}
		for i := range tc.args {
			if cmd.Args[i] != tc.args[i] {
				t.Errorf("%q: 参数 %d 期望 %q 实际 %q", tc.line, i, tc.args[i], cmd.Args[i])
			}
		}
	}
}

func TestUnescape(t *testing.T) {
	if got := Unescape("//hello"); got != "/hello" {
		t.Errorf("转义应去掉一个斜杠，实际: %q", got)
	}
	if got := Unescape("hello"); got != "hello" {
		t.Errorf("普通文本不应被修改，实际: %q", got)
	}
}
