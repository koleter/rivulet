package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"dbplan/framework"
	"dbplan/framework/scaffold"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: dbplan demo | scaffold -profile kv -out PATH -root PATH")
	}
	switch os.Args[1] {
	case "demo":
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return framework.Demo(ctx, os.Stdout)
	case "scaffold":
		flags := flag.NewFlagSet("scaffold", flag.ContinueOnError)
		profile := flags.String("profile", "kv", "database model")
		out := flags.String("out", "", "new database project directory")
		root := flags.String("root", "..", "directory containing db-* modules")
		if err := flags.Parse(os.Args[2:]); err != nil {
			return err
		}
		if err := scaffold.Generate(scaffold.Options{Root: *root, Output: *out, Profile: *profile}); err != nil {
			return err
		}
		fmt.Fprintln(os.Stdout, "generated:", *out)
		return nil
	default:
		return fmt.Errorf("unknown command")
	}
}
