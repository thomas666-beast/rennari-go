// Package config loads the private YAML files.
package config

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"runtime"

	"gopkg.in/yaml.v3"
)

var tokenRe = regexp.MustCompile(`^[A-Za-z0-9._~-]{32,256}$`)

type Server struct {
	Listen         string   `yaml:"LISTEN"`
	TokenApp       string   `yaml:"TOKEN_APP"`
	AllowedOrigins []string `yaml:"ALLOWED_ORIGINS"`
	Recovery       bool     `yaml:"RECOVERY"`
	Serializer     string   `yaml:"SERIALIZER"`
}

type Client struct {
	URL        string `yaml:"URL"`
	TokenApp   string `yaml:"TOKEN_APP"`
	Serializer string `yaml:"SERIALIZER"`
}

func LoadServer(path string) (*Server, error) {
	cfg := &Server{Listen: "127.0.0.1:8080"}
	if err := load(path, cfg); err != nil {
		return nil, err
	}
	if err := check(cfg.TokenApp, cfg.Serializer); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

func LoadClient(path string) (*Client, error) {
	cfg := &Client{URL: "ws://127.0.0.1:8080/ws"}
	if err := load(path, cfg); err != nil {
		return nil, err
	}
	if err := check(cfg.TokenApp, cfg.Serializer); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

func check(token, serializer string) error {
	if !tokenRe.MatchString(token) || token == "CHANGE_ME" {
		return errors.New("TOKEN_APP must be 32-256 characters from A-Za-z0-9._~-")
	}
	if serializer != "" && serializer != "msgpack" && serializer != "json" {
		return fmt.Errorf("SERIALIZER must be msgpack or json, got %q", serializer)
	}
	return nil
}

func load(path string, out interface{}) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%s must be private: run chmod 600 %s", path, path)
	}

	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	decoder := yaml.NewDecoder(f)
	decoder.KnownFields(true)
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}
