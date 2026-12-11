package generator

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func generateInto(t *testing.T, kind Kind, name string, src Source) string {
	t.Helper()
	created, err := Generate(kind, name, src, t.TempDir())
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	return created.Dir
}

func walk(t *testing.T, root string, visit func(path string, data []byte)) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		visit(path, data)
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
}

func TestGeneratedGoFilesParse(t *testing.T) {
	for _, kind := range []Kind{Lite, App} {
		dir := generateInto(t, kind, "chat_demo", Source{})
		walk(t, dir, func(path string, data []byte) {
			if !strings.HasSuffix(path, ".go") {
				return
			}
			if _, err := parser.ParseFile(token.NewFileSet(), path, data, parser.AllErrors); err != nil {
				t.Errorf("%s does not parse: %v", path, err)
			}
		})
	}
}

func TestNoUnexpandedMarkers(t *testing.T) {
	for _, kind := range []Kind{Lite, App} {
		dir := generateInto(t, kind, "chat_demo", Source{})
		walk(t, dir, func(path string, data []byte) {
			if strings.Contains(string(data), "__") {
				t.Errorf("%s contains an unexpanded marker", path)
			}
		})
	}
}

func TestSharedTokenInPrivateFiles(t *testing.T) {
	cases := map[Kind][2]string{
		Lite: {"server.yml", "client.yml"},
		App:  {"server/server.yml", "client/client.yml"},
	}
	for kind, names := range cases {
		dir := generateInto(t, kind, "chat_demo", Source{})
		var tokens []string
		for _, name := range names {
			path := filepath.Join(dir, filepath.FromSlash(name))
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range strings.Split(string(data), "\n") {
				if strings.HasPrefix(line, "TOKEN_APP: ") {
					tokens = append(tokens, strings.TrimPrefix(line, "TOKEN_APP: "))
				}
			}
			if runtime.GOOS != "windows" {
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if info.Mode().Perm()&0o077 != 0 {
					t.Errorf("%s is not private: %v", name, info.Mode().Perm())
				}
			}
		}
		if len(tokens) != 2 || tokens[0] != tokens[1] || len(tokens[0]) != 48 {
			t.Errorf("tokens = %v, want two equal 48-character tokens", tokens)
		}
	}
}

func TestInvalidNames(t *testing.T) {
	for _, name := range []string{"", "Chat", "1chat", "has space", "server", "rennari", "a/b", "../x"} {
		if ValidName(name) {
			t.Errorf("%q should be invalid", name)
		}
		if _, err := Generate(Lite, name, Source{}, t.TempDir()); err == nil {
			t.Errorf("Generate accepted %q", name)
		}
	}
	for _, name := range []string{"chat", "chat_demo", "chat-demo", "a1"} {
		if !ValidName(name) {
			t.Errorf("%q should be valid", name)
		}
	}
}

func TestExistingDirectoryIsNotReplaced(t *testing.T) {
	base := t.TempDir()
	if err := os.Mkdir(filepath.Join(base, "chat_demo"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Generate(Lite, "chat_demo", Source{}, base); err == nil {
		t.Fatal("expected an error for an existing directory")
	}
}

func TestPathSourceWritesReplace(t *testing.T) {
	checkout := t.TempDir()
	if err := os.WriteFile(filepath.Join(checkout, "go.mod"), []byte("module x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dir := generateInto(t, Lite, "chat_demo", Source{Kind: SourcePath, Value: checkout})
	data, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "replace "+modulePath+" =>") {
		t.Errorf("go.mod has no replace directive:\n%s", data)
	}
}

func TestVersionSource(t *testing.T) {
	dir := generateInto(t, App, "chat_demo", Source{Kind: SourceVersion, Value: "v0.3.0"})
	data, _ := os.ReadFile(filepath.Join(dir, "go.mod"))
	if !strings.Contains(string(data), "require "+modulePath+" v0.3.0") {
		t.Errorf("go.mod does not pin the version:\n%s", data)
	}
	if _, err := Generate(App, "other", Source{Kind: SourceVersion, Value: "latest"}, t.TempDir()); err == nil {
		t.Error("expected an error for a bad version")
	}
}
