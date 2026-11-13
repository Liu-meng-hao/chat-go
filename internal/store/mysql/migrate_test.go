package mysql

import (
	"strings"
	"testing"
)

func TestMigrationFilesParse(t *testing.T) {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		t.Fatalf("读取迁移目录失败: %v", err)
	}
	if len(entries) < 5 {
		t.Fatalf("迁移文件数量不足，实际 %d", len(entries))
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		if _, err := parseVersion(e.Name()); err != nil {
			t.Errorf("%s: %v", e.Name(), err)
			continue
		}
		body, err := migrationFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			t.Fatalf("读取 %s 失败: %v", e.Name(), err)
		}
		stmts := splitStatements(string(body))
		if len(stmts) == 0 {
			t.Errorf("%s 未解析出任何语句", e.Name())
		}
		for i, stmt := range stmts {
			if strings.TrimSpace(stmt) == "" {
				t.Errorf("%s 第 %d 条语句为空", e.Name(), i+1)
			}
			if strings.HasPrefix(strings.TrimSpace(stmt), "--") {
				t.Errorf("%s 第 %d 条语句残留注释: %q", e.Name(), i+1, stmt)
			}
		}
	}
}

func TestSplitStatements(t *testing.T) {
	src := `-- 注释行应被忽略
CREATE TABLE t (
  id INT, -- 行内注释不参与切分
  name VARCHAR(10)
);
-- 中间注释
UPDATE t SET name = 'a';
`
	stmts := splitStatements(src)
	if len(stmts) != 2 {
		t.Fatalf("应解析出 2 条语句，实际 %d: %#v", len(stmts), stmts)
	}
	if !strings.HasPrefix(stmts[0], "CREATE TABLE") || !strings.HasPrefix(stmts[1], "UPDATE") {
		t.Fatalf("语句顺序或内容错误: %#v", stmts)
	}
}

func TestParseVersion(t *testing.T) {
	cases := map[string]int{
		"001_users.sql":         1,
		"002_users_profile.sql": 2,
		"005_user_sessions.sql": 5,
	}
	for name, want := range cases {
		got, err := parseVersion(name)
		if err != nil || got != want {
			t.Errorf("%s: 期望 %d 实际 %d (%v)", name, want, got, err)
		}
	}
	if _, err := parseVersion("users.sql"); err == nil {
		t.Error("缺少版本前缀应报错")
	}
}
