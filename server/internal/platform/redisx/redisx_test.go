package redisx

import "testing"

func TestKeys(t *testing.T) {
	if got := NewKeys("").Join("buf", "3"); got != "golog:buf:3" {
		t.Fatal(got)
	}
	if got := NewKeys("golog:test:t3:").Join("lease", "a"); got != "golog:test:t3:lease:a" {
		t.Fatal(got)
	}
	if got := NewKeys("x").Prefix(); got != "x:" {
		t.Fatal(got)
	}
}

func TestNewRequiresAddr(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("expected error")
	}
}
