package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dbplan/framework"
	"dbplan/framework/profile"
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
		return fmt.Errorf("usage: dbplan serve -config PATH | check-config -config PATH | demo | scaffold -profile kv -out PATH -root PATH")
	}
	switch os.Args[1] {
	case "serve", "check-config":
		flags := flag.NewFlagSet(os.Args[1], flag.ContinueOnError)
		path := flags.String("config", "", "JSON profile configuration")
		supervised := flags.Int("supervised-fd", 0, "supervisor lifeline descriptor; requires instance-lock")
		instanceLock := flags.String("instance-lock", "", "process lifetime ownership lock")
		if err := flags.Parse(os.Args[2:]); err != nil {
			return err
		}
		if *path == "" {
			return fmt.Errorf("-config required")
		}
		file, err := os.Open(*path)
		if err != nil {
			return err
		}
		config, err := profile.Decode(file)
		_ = file.Close()
		if err != nil {
			return err
		}
		runtime, err := profile.New(config, nil)
		if err != nil {
			return err
		}
		if os.Args[1] == "check-config" {
			return json.NewEncoder(os.Stdout).Encode(runtime.Manifest())
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if (*supervised > 0) != (*instanceLock != "") {
			return fmt.Errorf("supervised-fd and instance-lock must be set together")
		}
		if *supervised > 0 {
			lifeline := os.NewFile(uintptr(*supervised), "supervisor-lifeline")
			if lifeline == nil {
				return fmt.Errorf("invalid supervisor descriptor")
			}
			defer lifeline.Close()
			go func() { _, _ = io.Copy(io.Discard, lifeline); stop() }()
			release, err := (rivulet.FileOwnership{Path: *instanceLock}).Acquire(ctx)
			if err != nil {
				return err
			}
			defer release()
		}
		if err = runtime.Start(ctx); err != nil {
			return err
		}
		fmt.Fprintln(os.Stdout, "mysql-kv listening:", runtime.Address())
		<-ctx.Done()
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return runtime.Close(cleanup)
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
		return manage(os.Args[1], os.Args[2:])
	}
}
