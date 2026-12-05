// SPDX-License-Identifier: MIT

package iec61850_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The library tells whether a wait would wait for its own goroutine
// without goroutine identifiers (internal/oncall): no code of the module
// outside the tests reads a goroutine's stack text with runtime.Stack, and
// only tests import internal/leakcheck, which does. Packages of the
// module's other Go modules (scl/cmd/...) are skipped.
func TestNoGoroutineIdentity(t *testing.T) {
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != "." && (d.Name() == "testdata" || strings.HasPrefix(d.Name(), ".")) {
				return filepath.SkipDir
			}
			if path != "." {
				if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil {
					return filepath.SkipDir // another module
				}
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			if strings.HasSuffix(p, "/internal/goid") {
				t.Errorf("%s imports %s", path, p)
			}
			if strings.HasSuffix(p, "/internal/leakcheck") {
				t.Errorf("%s imports %s outside the tests", path, p)
			}
		}
		if filepath.ToSlash(filepath.Dir(path)) == "internal/leakcheck" {
			return nil // a test helper: it lists the goroutines a test leaked
		}
		ast.Inspect(f, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Stack" {
				return true
			}
			if x, ok := sel.X.(*ast.Ident); ok && x.Name == "runtime" {
				t.Errorf("%s: runtime.Stack outside the tests", fset.Position(sel.Pos()))
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
