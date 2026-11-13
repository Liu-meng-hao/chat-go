package idgen

import "testing"

func TestNewFormat(t *testing.T) {
	id := New()
	if len(id) != 26 {
		t.Fatalf("ULID 长度应为 26，实际 %d: %q", len(id), id)
	}
	for _, r := range id {
		ok := false
		for _, c := range crockford {
			if r == c {
				ok = true
				break
			}
		}
		if !ok {
			t.Fatalf("ULID 含非法字符 %q: %q", r, id)
		}
	}
}

func TestNewUniqueAndOrdered(t *testing.T) {
	seen := make(map[string]bool, 1000)
	prev := New()
	for i := 0; i < 1000; i++ {
		id := New()
		if seen[id] {
			t.Fatalf("生成了重复 ULID: %q", id)
		}
		seen[id] = true
		if id[:10] < prev[:10] {
			t.Fatalf("ULID 时间前缀应非递减: %q < %q", id[:10], prev[:10])
		}
		prev = id
	}
}
