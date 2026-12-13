package tick_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Go code in a document must also be in a test file, where it is compiled and
// run. A link must lead to a file, a heading or a name that exists.
func TestDocuments(t *testing.T) {
	var documents []string
	var tests strings.Builder
	err := filepath.WalkDir(".", func(path string, _ fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case strings.HasSuffix(path, ".md"):
			documents = append(documents, path)
		case strings.HasSuffix(path, "_test.go"):
			code, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			tests.WriteString(withoutIndent(string(code)))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(documents) == 0 {
		t.Fatal("found no documents")
	}
	block := regexp.MustCompile("(?s)```go\n(.*?)```")
	code := regexp.MustCompile("(?s)```.*?```|`[^`\n]*`") // can look like a link, as in AsType[T](err)
	link := regexp.MustCompile(`\]\(([^)#:]*)(?:#([^)]*))?\)`)
	for _, path := range documents {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range block.FindAllStringSubmatch(string(text), -1) {
			if !strings.Contains(tests.String(), withoutIndent(m[1])) {
				t.Errorf("%s: this code is in no test file:\n%s", path, m[1])
			}
		}
		for _, m := range link.FindAllStringSubmatch(code.ReplaceAllString(string(text), ""), -1) {
			target := path
			if m[1] != "" {
				target = filepath.Join(filepath.Dir(path), m[1])
			}
			if _, err := os.Stat(target); err != nil {
				t.Errorf("%s: broken link: %v", path, err)
			} else if m[2] != "" && !headings(t, target)[m[2]] {
				t.Errorf("%s: %s has no heading #%s", path, target, m[2])
			}
		}
		for _, m := range reference.FindAllStringSubmatch(string(text), -1) {
			if dir := "." + m[1]; m[2] != "" && !exported(t, dir)[m[2]] {
				t.Errorf("%s: %s has no exported name %s", path, dir, m[2])
			}
		}
	}
}

// A reader must find each function from the first page.
func TestReadmeLinksEachFunction(t *testing.T) {
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	for name := range exported(t, ".") {
		if strings.Contains(name, ".") || strings.HasPrefix(name, "Err") {
			continue
		}
		if !strings.Contains(string(readme), "https://pkg.go.dev/github.com/leonardomso/tick#"+name+")") {
			t.Errorf("README.md has no link to the reference of %s", name)
		}
	}
}

// reference is a link to the page of a package, with the name that it leads to.
var reference = regexp.MustCompile(`https://pkg\.go\.dev/github\.com/leonardomso/tick(/\w+)?(?:#([\w.]+))?`)

// headings returns the anchors that GitHub gives to the headings of a document.
func headings(t *testing.T, path string) map[string]bool {
	t.Helper()
	text, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	anchors := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^#+ (.+)$`).FindAllStringSubmatch(string(text), -1) {
		plain := regexp.MustCompile(`[^\w\- ]`).ReplaceAllString(strings.ToLower(m[1]), "")
		anchors[strings.ReplaceAll(plain, " ", "-")] = true
	}
	return anchors
}

// exported returns the names that the package in dir gives to users. A method has the
// name of its type before it, as in Pool.Go.
func exported(t *testing.T, dir string) map[string]bool {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range file.Decls {
			for _, name := range declared(d) {
				if last := name[strings.LastIndex(name, ".")+1:]; ast.IsExported(name) && ast.IsExported(last) {
					names[name] = true
				}
			}
		}
	}
	return names
}

// declared returns the names that a declaration gives.
func declared(d ast.Decl) []string {
	switch d := d.(type) {
	case *ast.FuncDecl:
		if d.Recv == nil {
			return []string{d.Name.Name}
		}
		var receiver string
		ast.Inspect(d.Recv.List[0].Type, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && receiver == "" {
				receiver = id.Name // the type comes before its parameters
			}
			return true
		})
		return []string{receiver + "." + d.Name.Name}
	case *ast.GenDecl:
		var names []string
		for _, spec := range d.Specs {
			switch spec := spec.(type) {
			case *ast.TypeSpec:
				names = append(names, spec.Name.Name)
			case *ast.ValueSpec:
				for _, id := range spec.Names {
					names = append(names, id.Name)
				}
			}
		}
		return names
	}
	return nil
}

// withoutIndent removes the indent of each line, since an example is indented
// in its function and not in a document.
func withoutIndent(code string) string {
	var b strings.Builder
	for line := range strings.Lines(code) {
		b.WriteString(strings.TrimSpace(line) + "\n")
	}
	return b.String()
}
