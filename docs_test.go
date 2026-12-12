package tick_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Go code in a document must also be in a test file, where it is compiled and
// run. A link to a file must lead to one.
func TestDocuments(t *testing.T) {
	var documents []string
	var tests strings.Builder
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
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
	link := regexp.MustCompile(`\]\(([^)#:]+)(#[^)]*)?\)`)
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
			if _, err := os.Stat(filepath.Join(filepath.Dir(path), m[1])); err != nil {
				t.Errorf("%s: broken link: %v", path, err)
			}
		}
	}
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
