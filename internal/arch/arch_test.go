// Package arch checks the package rules of docs/design.md, section 3.
package arch

import (
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const (
	module = "github.com/gokcemkamisli/raft-scheduler/"
	root   = "../.."
)

// pureImports lists the standard packages a pure package may import. If names are
// given, it may use nothing else from that package.
var pureImports = map[string][]string{
	"bytes": nil, "cmp": nil, "container/heap": nil, "encoding/binary": nil, "errors": nil, "math": nil, "slices": nil, "strings": nil,
	"fmt":          {"Errorf", "Sprintf"},
	"maps":         {"Clone", "Copy", "Equal", "Keys"},
	"math/rand/v2": {"Rand"},
	"time":         {"Duration", "Nanosecond", "Microsecond", "Millisecond", "Second", "Minute", "Hour"},
}

// instead says what to do about a name that pureImports leaves out.
var instead = map[string]string{
	"fmt":          "return the text to the caller, who may print it",
	"maps":         "use slices.Sorted(maps.Keys(m))",
	"math/rand/v2": "take a *rand.Rand from the caller",
	"time":         "take the current time from the caller as a time.Duration",
}

type rule struct {
	pure    bool
	imports []string
}

func TestPackagesFollowTheDesign(t *testing.T) {
	rules := readRules(t)
	for dir, files := range sourceFiles(t) {
		r, ok := rules[dir]
		if !ok {
			t.Errorf("%s is not in the table of docs/design.md, section 3: add it with its role and imports", dir)
			continue
		}
		fset := token.NewFileSet()
		var parsed []*ast.File
		for _, name := range files {
			f, err := parser.ParseFile(fset, filepath.Join(root, name), nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			parsed = append(parsed, f)
		}
		problems := checkDependencies(fset, dir, r, parsed)
		if r.pure {
			problems = append(problems, checkPure(t, fset, parsed)...)
		}
		for _, p := range problems {
			t.Error(p)
		}
	}
}

// readRules reads the package table of the design document.
func readRules(t *testing.T) map[string]rule {
	t.Helper()
	text, err := os.ReadFile(filepath.Join(root, "docs/design.md"))
	if err != nil {
		t.Fatal(err)
	}
	quoted := regexp.MustCompile("`([^`]+)`")
	names := func(cell string) (all []string) {
		for _, m := range quoted.FindAllStringSubmatch(cell, -1) {
			all = append(all, m[1])
		}
		return all
	}
	rules := map[string]rule{}
	_, table, _ := strings.Cut(string(text), "| Package | Role | Pure | May import |")
	table, _, _ = strings.Cut(table, "\n\n")
	for line := range strings.Lines(table) {
		if cells := strings.Split(line, "|"); len(cells) == 6 {
			for _, name := range names(cells[1]) {
				rules[name] = rule{pure: strings.TrimSpace(cells[3]) == "yes", imports: names(cells[4])}
			}
		}
	}
	if !rules["internal/raft"].pure {
		t.Fatal("docs/design.md, section 3: the package table is missing or does not call internal/raft pure")
	}
	return rules
}

// sourceFiles returns the Go files of each package. Test files are left out: they may
// use anything.
func sourceFiles(t *testing.T) map[string][]string {
	t.Helper()
	files := map[string][]string{}
	err := fs.WalkDir(os.DirFS(root), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && len(d.Name()) > 1 && d.Name()[0] == '.' {
			return fs.SkipDir
		}
		if strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			files[filepath.Dir(path)] = append(files[filepath.Dir(path)], path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func importPath(spec *ast.ImportSpec) string { return strings.Trim(spec.Path.Value, "`\"") }

func checkDependencies(fset *token.FileSet, dir string, r rule, files []*ast.File) (problems []string) {
	for _, f := range files {
		for _, spec := range f.Imports {
			path := importPath(spec)
			local, ok := strings.CutPrefix(path, module)
			if ok && !slices.Contains(r.imports, local) {
				problems = append(problems, fmt.Sprintf(
					"%s: %s must not import %s: move the code to a package that may, or change the table in docs/design.md, section 3",
					fset.Position(spec.Pos()), dir, local))
			}
		}
	}
	return problems
}

func checkPure(t *testing.T, fset *token.FileSet, files []*ast.File) (problems []string) {
	t.Helper()
	report := func(n ast.Node, format string, args ...any) {
		problems = append(problems, fmt.Sprintf("%s: %s", fset.Position(n.Pos()), fmt.Sprintf(format, args...)))
	}

	forbidden := false
	for _, f := range files {
		for _, spec := range f.Imports {
			path := importPath(spec)
			if _, ok := pureImports[path]; !ok && !strings.HasPrefix(path, module) {
				forbidden = true
				report(spec, "a pure package must not import %s: return an effect and let internal/replica or its caller perform it", path)
			}
		}
	}
	if forbidden {
		return problems
	}

	info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}, Uses: map[*ast.Ident]types.Object{}}
	conf := types.Config{Importer: importer.ForCompiler(fset, "source", nil)}
	if _, err := conf.Check("pure", fset, files, info); err != nil {
		t.Fatal(err)
	}
	uses := func(n ast.Node, pkg, name string) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		o := info.Uses[sel.Sel]
		return o != nil && o.Pkg() != nil && o.Pkg().Path() == pkg && o.Name() == name
	}

	sorted := map[ast.Node]bool{} // calls of maps.Keys whose result is sorted at once
	for _, f := range files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.GoStmt:
				report(n, "a pure package must not start goroutines: do the work in the caller's turn")
			case *ast.ChanType, *ast.SendStmt, *ast.SelectStmt:
				report(n, "a pure package must not use channels: take input as arguments and return output")
			case *ast.RangeStmt:
				switch info.TypeOf(n.X).Underlying().(type) {
				case *types.Map, *types.Interface: // A type parameter may stand for a map.
					report(n, "the order of a map is random: range over slices.Sorted(maps.Keys(m))")
				}
			case *ast.CallExpr:
				if uses(n.Fun, "slices", "Sorted") {
					if call, ok := n.Args[0].(*ast.CallExpr); ok {
						sorted[call.Fun] = true
					}
				}
			case *ast.SelectorExpr:
				if uses(n, "maps", "Keys") && !sorted[n] {
					report(n, "the order of maps.Keys is random: use slices.Sorted(maps.Keys(m))")
				}
			case *ast.Ident:
				o := info.Uses[n]
				if b, ok := o.(*types.Builtin); ok && strings.HasPrefix(b.Name(), "print") {
					report(n, "a pure package must not use %s: %s", b.Name(), instead["fmt"])
				}
				// Methods and fields have a type of their own, which was allowed.
				if o == nil || o.Pkg() == nil || o.Parent() != o.Pkg().Scope() {
					return true
				}
				if names := pureImports[o.Pkg().Path()]; names != nil && !slices.Contains(names, o.Name()) {
					report(n, "a pure package must not use %s.%s: %s", o.Pkg().Name(), o.Name(), instead[o.Pkg().Path()])
				}
			}
			return true
		})
	}
	return problems
}
