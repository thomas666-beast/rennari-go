// Package generator creates ready-to-run Rennari projects from embedded
// templates: a single-module "lite" project and a split "app" project.
package generator

import (
	"crypto/rand"
	"embed"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

//go:embed templates
var templatesFS embed.FS

const modulePath = "github.com/thomas666-beast/rennari-go"

type Kind int

const (
	Lite Kind = iota + 1
	App
)

type SourceKind int

const (
	// SourceRegistry leaves the rennari-go version to "go mod tidy" (latest).
	SourceRegistry SourceKind = iota
	// SourcePath points the project at a local checkout with a replace directive.
	SourcePath
	// SourceVersion pins a released version such as v0.3.0.
	SourceVersion
)

type Source struct {
	Kind  SourceKind
	Value string
}

type Created struct {
	Dir string
}

var (
	nameRe    = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)
	versionRe = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`)
	reserved  = map[string]bool{
		"rennari": true, "rennari-go": true, "rennari_go": true, "client": true,
		"server": true, "config": true, "internal": true, "main": true,
		"test": true, "std": true, "cmd": true, "vendor": true,
	}
)

func DefaultName(kind Kind) string {
	if kind == Lite {
		return "rennari_lite"
	}
	return "rennari_app"
}

func ValidName(name string) bool {
	return nameRe.MatchString(name) && !reserved[name]
}

func ValidVersion(version string) bool {
	return versionRe.MatchString(version)
}

type fileSpec struct {
	dest string
	tpl  string
	mode os.FileMode
}

func files(kind Kind) []fileSpec {
	switch kind {
	case Lite:
		return []fileSpec{
			{"go.mod", "common/go.mod.tpl", 0o644},
			{".gitignore", "lite/gitignore.tpl", 0o644},
			{"README.md", "lite/README.md.tpl", 0o644},
			{"server.yml", "common/server.yml.tpl", 0o600},
			{"client.yml", "common/client.yml.tpl", 0o600},
			{"internal/config/config.go", "common/config.go.tpl", 0o644},
			{"cmd/server/main.go", "lite/server_main.go.tpl", 0o644},
			{"cmd/client/main.go", "lite/client_main.go.tpl", 0o644},
		}
	case App:
		return []fileSpec{
			{"go.mod", "common/go.mod.tpl", 0o644},
			{".gitignore", "app/gitignore.tpl", 0o644},
			{"README.md", "app/README.md.tpl", 0o644},
			{"server/server.yml", "common/server.yml.tpl", 0o600},
			{"client/client.yml", "common/client.yml.tpl", 0o600},
			{"internal/config/config.go", "common/config.go.tpl", 0o644},
			{"server/main.go", "app/server_main.go.tpl", 0o644},
			{"server/events/register.go", "app/events_register.go.tpl", 0o644},
			{"server/events/ping.go", "app/events_ping.go.tpl", 0o644},
			{"server/events/chat.go", "app/events_chat.go.tpl", 0o644},
			{"client/main.go", "app/client_main.go.tpl", 0o644},
			{"client/events.go", "app/client_events.go.tpl", 0o644},
		}
	}
	return nil
}

func requireBlock(src Source) (string, error) {
	switch src.Kind {
	case SourceRegistry:
		return "", nil
	case SourceVersion:
		if !ValidVersion(src.Value) {
			return "", fmt.Errorf("invalid version %q (use a release such as v0.3.0)", src.Value)
		}
		return fmt.Sprintf("require %s %s\n", modulePath, src.Value), nil
	case SourcePath:
		abs, err := filepath.Abs(src.Value)
		if err != nil {
			return "", fmt.Errorf("cannot use path %q: %w", src.Value, err)
		}
		info, err := os.Stat(abs)
		if err != nil || !info.IsDir() {
			return "", fmt.Errorf("cannot use path %q: not a directory", src.Value)
		}
		if _, err := os.Stat(filepath.Join(abs, "go.mod")); err != nil {
			return "", fmt.Errorf("cannot use path %q: no go.mod found", src.Value)
		}
		if strings.ContainsAny(abs, "\n\r") {
			return "", fmt.Errorf("invalid path %q", src.Value)
		}
		return fmt.Sprintf("require %s v0.0.0\n\nreplace %s => %s\n",
			modulePath, modulePath, strconv.Quote(filepath.ToSlash(abs))), nil
	}
	return "", fmt.Errorf("unknown source")
}

// newToken returns a random 48-character app token.
func newToken() (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// Generate creates base/name from the templates. It never replaces an existing
// directory and removes everything it wrote if a step fails.
func Generate(kind Kind, name string, src Source, base string) (*Created, error) {
	if !ValidName(name) {
		return nil, fmt.Errorf("invalid project name %q (use lowercase letters, digits, '-' or '_', starting with a letter, e.g. chat_demo)", name)
	}
	specs := files(kind)
	if specs == nil {
		return nil, fmt.Errorf("unknown project kind")
	}
	require, err := requireBlock(src)
	if err != nil {
		return nil, err
	}
	token, err := newToken()
	if err != nil {
		return nil, err
	}

	serverConfig, clientConfig := "server.yml", "client.yml"
	if kind == App {
		serverConfig, clientConfig = "server/server.yml", "client/client.yml"
	}
	replacer := strings.NewReplacer(
		"__NAME__", name,
		"__REQUIRE__", require,
		"__TOKEN_APP__", token,
		"__SERVER_CONFIG__", serverConfig,
		"__CLIENT_CONFIG__", clientConfig,
	)

	type rendered struct {
		spec fileSpec
		text string
	}
	var out []rendered
	for _, spec := range specs {
		raw, err := templatesFS.ReadFile("templates/" + spec.tpl)
		if err != nil {
			return nil, fmt.Errorf("missing template %s: %w", spec.tpl, err)
		}
		out = append(out, rendered{spec, replacer.Replace(string(raw))})
	}

	root := filepath.Join(base, name)
	if err := os.Mkdir(root, 0o755); err != nil {
		return nil, fmt.Errorf("cannot create %q (existing destinations are not overwritten): %w", root, err)
	}

	var written, dirs []string
	dirs = append(dirs, root)
	fail := func(err error) (*Created, error) {
		for i := len(written) - 1; i >= 0; i-- {
			_ = os.Remove(written[i])
		}
		for i := len(dirs) - 1; i >= 0; i-- {
			_ = os.Remove(dirs[i])
		}
		return nil, err
	}

	for _, r := range out {
		path := filepath.Join(root, filepath.FromSlash(r.spec.dest))

		var missing []string
		for cursor := filepath.Dir(path); ; cursor = filepath.Dir(cursor) {
			if _, err := os.Stat(cursor); err == nil {
				break
			}
			missing = append(missing, cursor)
		}
		for i := len(missing) - 1; i >= 0; i-- {
			if err := os.Mkdir(missing[i], 0o755); err != nil {
				return fail(fmt.Errorf("cannot create %q: %w", missing[i], err))
			}
			dirs = append(dirs, missing[i])
		}

		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, r.spec.mode)
		if err != nil {
			return fail(fmt.Errorf("cannot create %q: %w", path, err))
		}
		written = append(written, path)
		if _, err := f.WriteString(r.text); err != nil {
			_ = f.Close()
			return fail(fmt.Errorf("cannot write %q: %w", path, err))
		}
		if err := f.Close(); err != nil {
			return fail(fmt.Errorf("cannot write %q: %w", path, err))
		}
	}

	return &Created{Dir: root}, nil
}
