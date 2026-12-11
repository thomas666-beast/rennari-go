package main

import (
	"fmt"
	"os"

	rennari "github.com/thomas666-beast/rennari-go"
	"github.com/thomas666-beast/rennari-go/generator"
)

const usage = `Usage:
  rennari generate lite_app [NAME] [--path DIR | --version VERSION]   (alias: lite)
  rennari generate app [NAME] [--path DIR | --version VERSION]
  rennari --version
  rennari help

Lite creates one module with readable server and client programs; App splits
them into server/ and client/ with one file per event.
Both use private YAML files that already hold a matching generated TOKEN_APP,
so no token exports are needed.
Defaults: rennari_lite and rennari_app. Existing folders are never replaced.
`

func main() {
	os.Exit(run(os.Args[1:]))
}

func usageError() int {
	fmt.Fprint(os.Stderr, usage)
	return 2
}

func run(args []string) int {
	if len(args) == 0 {
		return usageError()
	}
	switch args[0] {
	case "help", "--help", "-h":
		if len(args) == 1 {
			fmt.Print(usage)
			return 0
		}
	case "version", "--version":
		if len(args) == 1 {
			fmt.Println("rennari", rennari.Version)
			return 0
		}
	case "generate":
		return runGenerate(args[1:])
	}
	return usageError()
}

func runGenerate(args []string) int {
	var positional []string
	var source generator.Source
	haveSource := false

	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--path" || arg == "--version":
			if haveSource || i+1 >= len(args) {
				return usageError()
			}
			i++
			value := args[i]
			if value == "" || len(value) > 1 && value[:2] == "--" {
				return usageError()
			}
			haveSource = true
			if arg == "--path" {
				source = generator.Source{Kind: generator.SourcePath, Value: value}
			} else {
				source = generator.Source{Kind: generator.SourceVersion, Value: value}
			}
		case len(arg) > 0 && arg[0] == '-':
			return usageError()
		default:
			positional = append(positional, arg)
		}
	}

	if len(positional) == 0 || len(positional) > 2 {
		return usageError()
	}
	var kind generator.Kind
	switch positional[0] {
	case "lite", "lite_app":
		kind = generator.Lite
	case "app":
		kind = generator.App
	default:
		return usageError()
	}
	name := generator.DefaultName(kind)
	if len(positional) == 2 {
		name = positional[1]
	}

	created, err := generator.Generate(kind, name, source, ".")
	if err != nil {
		fmt.Fprintf(os.Stderr, "rennari: %v\n", err)
		if len(err.Error()) >= 20 && err.Error()[:20] == "invalid project name" {
			return 2
		}
		return 1
	}

	serverCmd, clientCmd := "./cmd/server", "./cmd/client"
	if kind == generator.App {
		serverCmd, clientCmd = "./server", "./client"
	}
	fmt.Printf("Created '%s'.\n", created.Dir)
	fmt.Println("The private YAML files already hold a matching TOKEN_APP. Never commit them.")
	fmt.Printf("From that directory:\n  go mod tidy\n  go run %s\nand in another terminal:\n  go run %s\n", serverCmd, clientCmd)
	return 0
}
