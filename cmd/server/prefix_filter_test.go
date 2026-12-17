package main

import (
	"fmt"
	"testing"
)

func newFilter() *PrefixFilter {
	return &PrefixFilter{root: newNode()}
}

func contains(list []*Consumer, c *Consumer) bool {
	for _, x := range list {
		if x == c {
			return true
		}
	}
	return false
}

func TestMatchBasic(t *testing.T) {
	cases := []struct {
		name, prefix, key string
		want              int
	}{
		{"exact", "user", "user", 1},
		{"partial", "user", "user.login", 1},
		{"no match", "user", "admin", 0},
		{"prefix longer than key", "user.login", "user", 0},
		{"same start, different end", "user.login", "user.logout", 0},
		{"empty prefix, normal key", "", "anything", 1},
		{"empty prefix, empty key", "", "", 1},
		{"non-empty prefix, empty key", "user", "", 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFilter()
			f.Insert(c.prefix, &Consumer{})
			if got := len(f.Match(c.key)); got != c.want {
				t.Errorf("prefix %q key %q: got %d, want %d",
					c.prefix, c.key, got, c.want)
			}
		})
	}
}

func TestMatchEmptyFilter(t *testing.T) {
	f := newFilter()
	if got := len(f.Match("user")); got != 0 {
		t.Errorf("empty filter: got %d matches, want 0", got)
	}
	if got := len(f.Match("")); got != 0 {
		t.Errorf("empty filter, empty key: got %d, want 0", got)
	}
}

func TestEmptyPrefixReceivesEverything(t *testing.T) {
	f := newFilter()
	all := &Consumer{}
	f.Insert("", all)
	for _, key := range []string{"", "a", "user", "user.login.ok"} {
		if !contains(f.Match(key), all) {
			t.Errorf("empty-prefix consumer missed key %q", key)
		}
	}
}

func TestSeveralConsumersSamePrefix(t *testing.T) {
	f := newFilter()
	a, b, c := &Consumer{}, &Consumer{}, &Consumer{}
	f.Insert("user", a)
	f.Insert("user", b)
	f.Insert("user", c)
	got := f.Match("user.create")
	if len(got) != 3 {
		t.Fatalf("got %d consumers, want 3", len(got))
	}
	for _, x := range []*Consumer{a, b, c} {
		if !contains(got, x) {
			t.Errorf("consumer missing from the result")
		}
	}
}

func TestMixedPrefixes(t *testing.T) {
	f := newFilter()
	all, user, login := &Consumer{}, &Consumer{}, &Consumer{}
	f.Insert("", all)
	f.Insert("user", user)
	f.Insert("user.login", login)

	got := f.Match("user.login.ok")
	if len(got) != 3 {
		t.Errorf("user.login.ok: got %d, want 3", len(got))
	}

	got = f.Match("user.create")
	if len(got) != 2 || !contains(got, all) || !contains(got, user) {
		t.Errorf("user.create: want all + user, got %d consumers", len(got))
	}

	got = f.Match("admin")
	if len(got) != 1 || !contains(got, all) {
		t.Errorf("admin: want only the empty-prefix consumer, got %d", len(got))
	}
}

func TestRemove(t *testing.T) {
	f := newFilter()
	a, b := &Consumer{}, &Consumer{}
	f.Insert("user", a)
	f.Insert("user", b)

	f.Remove("user", a)
	got := f.Match("user.login")
	if len(got) != 1 || !contains(got, b) {
		t.Errorf("after Remove: want only b, got %d consumers", len(got))
	}

	f.Remove("user", b)
	if got := len(f.Match("user.login")); got != 0 {
		t.Errorf("after removing both: got %d, want 0", got)
	}
}

func TestRemoveEmptyPrefix(t *testing.T) {
	f := newFilter()
	all := &Consumer{}
	f.Insert("", all)
	f.Remove("", all)
	if got := len(f.Match("anything")); got != 0 {
		t.Errorf("got %d after removing empty prefix, want 0", got)
	}
}

func TestRemoveAbsent(t *testing.T) {
	f := newFilter()
	kept := &Consumer{}
	f.Insert("user", kept)

	f.Remove("nothing", &Consumer{})
	f.Remove("user", &Consumer{})
	f.Remove("user.login", kept)
	newFilter().Remove("user", kept)

	if got := f.Match("user"); len(got) != 1 || !contains(got, kept) {
		t.Errorf("Remove of absent consumers changed the filter")
	}
}

func TestLargeScale(t *testing.T) {
	const n = 5000
	f := newFilter()
	all := &Consumer{}
	f.Insert("", all)
	consumers := make([]*Consumer, n)
	for i := 0; i < n; i++ {
		consumers[i] = &Consumer{}
		f.Insert(fmt.Sprintf("k%05d", i), consumers[i])
	}

	for _, i := range []int{0, 1, 42, n / 2, n - 1} {
		key := fmt.Sprintf("k%05d.suffix", i)
		got := f.Match(key)
		if len(got) != 2 || !contains(got, all) || !contains(got, consumers[i]) {
			t.Errorf("key %q: got %d consumers, want 2", key, len(got))
		}
	}
	if got := f.Match("unknown"); len(got) != 1 || !contains(got, all) {
		t.Errorf("unknown key: got %d, want only the empty-prefix one", len(got))
	}

	for i := 0; i < n; i += 2 {
		f.Remove(fmt.Sprintf("k%05d", i), consumers[i])
	}
	if got := len(f.Match("k00002.x")); got != 1 {
		t.Errorf("removed consumer still matches: got %d, want 1", got)
	}
	if got := len(f.Match("k00003.x")); got != 2 {
		t.Errorf("kept consumer lost: got %d, want 2", got)
	}
}
