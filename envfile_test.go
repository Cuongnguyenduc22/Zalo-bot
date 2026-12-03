package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseEnvLine(t *testing.T) {
	cases := []struct {
		in, key, val string
		ok           bool
	}{
		{"A=1", "A", "1", true},
		{"A = 1", "A", "1", true},
		{"export A=1", "A", "1", true},
		{`A="x y"`, "A", "x y", true},
		{`A='x'`, "A", "x", true},
		{"A=p@ss=word#1", "A", "p@ss=word#1", true}, // '=' and '#' inside a value are kept
		{"A=", "A", "", true},
		{"A=1\r", "A", "1", true},
		{"\xef\xbb\xbfA=1", "A", "1", true},
		{"# comment", "", "", false},
		{"", "", "", false},
		{"=1", "", "", false},
		{"no equals", "", "", false},
		{"A B=1", "", "", false},
	}
	for _, c := range cases {
		k, v, ok := parseEnvLine(c.in)
		if ok != c.ok || k != c.key || v != c.val {
			t.Errorf("%q -> (%q,%q,%v), want (%q,%q,%v)", c.in, k, v, ok, c.key, c.val, c.ok)
		}
	}
}

func TestLoadDotEnvKeepsExistingAndHandlesLastLineWithoutNewline(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, ".env")
	// CRLF endings, and no newline after the last line.
	if err := os.WriteFile(p, []byte("ENVTEST_A = one\r\nENVTEST_B=two\r\nENVTEST_C=three"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ENVTEST_B", "from-process")
	t.Cleanup(func() { os.Unsetenv("ENVTEST_A"); os.Unsetenv("ENVTEST_C") })

	set, err := loadDotEnv(p)
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("ENVTEST_A") != "one" || os.Getenv("ENVTEST_C") != "three" {
		t.Fatalf("A=%q C=%q", os.Getenv("ENVTEST_A"), os.Getenv("ENVTEST_C"))
	}
	if os.Getenv("ENVTEST_B") != "from-process" {
		t.Fatal("a variable already in the environment must win over the file")
	}
	if len(set) != 2 {
		t.Fatalf("set %v", set)
	}
}

func TestLoadDotEnvMissingFileIsFine(t *testing.T) {
	if set, err := loadDotEnv(filepath.Join(t.TempDir(), "nope")); err != nil || len(set) != 0 {
		t.Fatalf("%v %v", set, err)
	}
}
