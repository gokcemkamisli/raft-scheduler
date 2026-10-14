package arch

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

func parse(t *testing.T, source string) (*token.FileSet, []*ast.File) {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "example.go", "package example\n"+source, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	return fset, []*ast.File{f}
}

// Every rule for pure packages has an example that must fail.
func TestImpureCodeIsRejected(t *testing.T) {
	for _, tc := range []struct{ name, source, want string }{
		{"network", `import _ "net"`, "must not import net"},
		{"disk", `import _ "os"`, "must not import os"},
		{"concurrency", `import _ "sync"`, "must not import sync"},
		{"old random package", `import _ "math/rand"`, "must not import math/rand"},
		{"global randomness", `import "math/rand/v2"; var _ = rand.IntN(6)`, "must not use rand.IntN: take a *rand.Rand"},
		{"clock", `import "time"; var _ = time.Now()`, "must not use time.Now: take the current time"},
		{"clock under another name", `import clock "time"; var _ = clock.Since`, "must not use time.Since"},
		{"clock without a name", `import . "time"; var _ = Now()`, "must not use time.Now"},
		{"timer", `import "time"; var _ = time.After`, "must not use time.After"},
		{"printing", `import "fmt"; func f() { fmt.Println() }`, "must not use fmt.Println"},
		{"builtin printing", `func f() { println() }`, "must not use println"},
		{"goroutine", `func f() { go f() }`, "must not start goroutines"},
		{"channel type", `var c chan int`, "must not use channels"},
		{"select", `func f() { select {} }`, "must not use channels"},
		{"map range", `func f(m map[int]int) { for range m {} }`, "slices.Sorted(maps.Keys(m))"},
		{"named map range", `type set map[int]bool; func f(s set) { for k := range s { _ = k } }`, "slices.Sorted(maps.Keys(m))"},
		{"range over a type parameter", `func f[M ~map[int]int](m M) { for range m {} }`, "slices.Sorted(maps.Keys(m))"},
		{"map callback", `import "maps"; func f(m map[int]int) { maps.DeleteFunc(m, nil) }`, "must not use maps.DeleteFunc"},
		{"unsorted keys", `import "maps"; func f(m map[int]int) { for range maps.Keys(m) {} }`, "the order of maps.Keys is random"},
		{"map values", `import "maps"; func f(m map[int]int) { for range maps.Values(m) {} }`, "must not use maps.Values"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fset, files := parse(t, tc.source)
			problems := strings.Join(checkPure(t, fset, files), "\n")
			if !strings.Contains(problems, tc.want) {
				t.Errorf("problems = %q, want one with %q", problems, tc.want)
			}
		})
	}
}

func TestPureCodeIsAccepted(t *testing.T) {
	fset, files := parse(t, `
import ("maps"; "math/rand/v2"; "slices"; "time")
type s struct { rand *rand.Rand; now time.Duration }
func (s *s) f(m map[int]int) time.Duration {
	for _, k := range slices.Sorted(maps.Keys(m)) { delete(m, k) }
	return s.now + time.Second + time.Duration(s.rand.Int64N(9))
}`)
	if problems := checkPure(t, fset, files); len(problems) > 0 {
		t.Errorf("problems = %q, want none", problems)
	}
}

func TestForbiddenDependencyIsRejected(t *testing.T) {
	fset, files := parse(t, `import _ "`+module+`internal/store"`)
	problems := checkDependencies(fset, "internal/raft", rule{}, files)
	if len(problems) != 1 || !strings.Contains(problems[0], "internal/raft must not import internal/store") {
		t.Errorf("problems = %q, want one about internal/store", problems)
	}
	if problems := checkDependencies(fset, "internal/replica", rule{imports: []string{"internal/store"}}, files); len(problems) > 0 {
		t.Errorf("problems = %q for an allowed import, want none", problems)
	}
}
