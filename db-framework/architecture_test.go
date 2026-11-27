package framework_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Enforce the library boundary without downloading irrelevant transitive test
// module metadata. Each library may import itself and third parties, not local
// sibling libraries or framework packages, even from its own tests/examples.
func TestIndependentLibraryDependencies(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	const rivuletModule = "github.com/koleter/rivulet"
	isProjectModule := func(path string) bool {
		return strings.HasPrefix(path, "dbplan/") || path == rivuletModule || strings.HasPrefix(path, rivuletModule+"/")
	}
	for _, library := range []struct{ name, directory, module string }{{"storage", "db-storage", "dbplan/storage"}, {"rivulet", "rivulet", rivuletModule}} {
		name := library.name
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(root, library.directory)
			own := library.module
			module, err := os.ReadFile(filepath.Join(dir, "go.mod"))
			if err != nil {
				t.Fatal(err)
			}
			for _, word := range strings.Fields(string(module)) {
				if isProjectModule(word) && word != own {
					t.Fatalf("local module dependency: %s", word)
				}
			}
			err = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if entry.IsDir() || filepath.Ext(path) != ".go" {
					return nil
				}
				file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
				if err != nil {
					return err
				}
				for _, spec := range file.Imports {
					imported, err := strconv.Unquote(spec.Path.Value)
					if err != nil {
						return err
					}
					if isProjectModule(imported) && imported != own && !strings.HasPrefix(imported, own+"/") {
						t.Errorf("%s imports %s", path, imported)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
