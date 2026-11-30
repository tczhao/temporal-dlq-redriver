package admin_test

import (
	"bytes"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

var repoRoot = filepath.Join("..", "..")

func sources(t *testing.T) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(repoRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		if d.IsDir() || filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		files[path] = src
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := files[filepath.Join(repoRoot, "internal", "admin", "admin.go")]; !ok {
		t.Fatalf("scan from %s missed internal/admin", repoRoot)
	}
	return files
}

func TestNoSourceMentionsPurgeOrAddTasks(t *testing.T) {
	for path, src := range sources(t) {
		for _, name := range []string{"PurgeDLQTasks", "PurgeDLQMessages", "AddTasks"} {
			if bytes.Contains(src, []byte(name)) {
				t.Errorf("%s mentions %s", path, name)
			}
		}
	}
}

func TestOnlyAdminImportsServerAndOnlyItsProtos(t *testing.T) {
	adminDir := filepath.Join(repoRoot, "internal", "admin")
	for path, src := range sources(t) {
		f, err := parser.ParseFile(token.NewFileSet(), path, src, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(p+"/", "go.temporal.io/server/") {
				continue
			}
			if !strings.HasPrefix(p, "go.temporal.io/server/api/") {
				t.Errorf("%s imports %s, which is not a proto package", path, p)
			}
			if filepath.Dir(path) != adminDir {
				t.Errorf("%s imports %s outside internal/admin", path, p)
			}
		}
	}
}
