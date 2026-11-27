package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"dbplan/framework"
	"dbplan/framework/profile"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

func loadConfig(path string) (profile.Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return profile.Config{}, err
	}
	defer file.Close()
	return profile.Decode(file)
}
func manage(command string, args []string) error {
	allowed := map[string]bool{"init-cluster": true, "status": true, "place": true, "resume-placement": true, "balance": true, "backup": true, "switch": true, "resume-switch": true, "rejoin": true, "end-maintenance": true, "agent": true, "start-node": true, "stop-node": true}
	if !allowed[command] {
		return fmt.Errorf("unknown command %q; use serve/check-config/init-cluster/status/place/resume-placement/balance/backup/switch/resume-switch/rejoin/end-maintenance/agent/demo/scaffold", command)
	}
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	path := flags.String("config", "", "profile JSON (agent JSON for agent command)")
	group := flags.String("group", "", "shard ID")
	id := flags.String("id", "", "stable operation ID")
	primary := flags.String("primary", "", "desired primary")
	followers := flags.String("followers", "", "comma-separated desired followers")
	epoch := flags.Uint64("epoch", 0, "observed epoch (required for switch)")
	acks := flags.Int("acks", -1, "required follower ACKs; -1 preserves policy")
	condition := flags.String("condition", "", "received/applied/durable; empty preserves policy")
	weaken := flags.Bool("allow-weaken", false, "explicitly allow reducing replication guarantees")
	node := flags.String("node", "", "rejoining node ID")
	out := flags.String("out", "", "new backup artifact path")
	moves := flags.Int("max-moves", 1, "maximum placements per balance pass")
	interval := flags.Duration("interval", 0, "repeat balance pass; zero executes once")
	rate := flags.Int64("bytes-per-second", 0, "archive bandwidth budget; zero unlimited")
	max := flags.Int64("max-bytes", 0, "maximum transfer bytes; zero unlimited")
	timeout := flags.Duration("timeout", 5*time.Minute, "management operation budget")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *path == "" {
		return fmt.Errorf("-config required")
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if command == "agent" {
		return runAgent(root, *path)
	}
	c, err := loadConfig(*path)
	if err != nil {
		return err
	}
	control, err := profile.OpenControl(c, nil)
	if err != nil {
		return err
	}
	defer control.Close()
	budget := replication.TransferOptions{BytesPerSecond: *rate, MaxBytes: *max}
	if err = budget.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(root, *timeout)
	defer cancel()
	var result any
	switch command {
	case "init-cluster":
		err = control.Initialize(ctx)
		result = map[string]string{"status": "initialized"}
	case "status":
		result, err = control.Store.Snapshot(ctx)
	case "backup":
		if *out == "" {
			return fmt.Errorf("-out required")
		}
		result, err = control.Backup(ctx, *out, framework.BackupOptions{Transfer: budget, MaxBytes: *max})
	case "start-node", "stop-node":
		if *node == "" {
			return fmt.Errorf("-node required")
		}
		owned, release, e := rivulet.AcquireManagement(ctx, control.Ownership)
		if e != nil {
			return e
		}
		defer release()
		platform := control.Platform()
		if command == "start-node" {
			err = platform.Start(owned, *node)
		} else {
			err = platform.Fence(owned, *node, 0)
		}
		if err == nil {
			result, err = platform.Status(owned, *node)
		}
	case "end-maintenance":
		if *id == "" {
			return fmt.Errorf("-id required")
		}
		owned, release, e := rivulet.AcquireManagement(ctx, control.Ownership)
		if e != nil {
			return e
		}
		defer release()
		err = control.Client.EndMaintenance(owned, *id)
		result = map[string]string{"status": "maintenance ended"}
	default:
		manager, e := control.Manager(budget)
		if e != nil {
			return e
		}
		switch command {
		case "place":
			if *id == "" || *group == "" || *primary == "" {
				return fmt.Errorf("place needs -id -group -primary and desired -followers")
			}
			topology, e := control.Store.Snapshot(ctx)
			if e != nil {
				return e
			}
			g, ok := topology.Groups[*group]
			if !ok || g.Policy == nil {
				return fmt.Errorf("group and declared policy required")
			}
			policy := *g.Policy
			if *acks >= 0 {
				policy.Kind = "count"
				policy.Count = *acks
			}
			if *condition != "" {
				policy.Condition = *condition
			}
			observed := *epoch
			if observed == 0 {
				observed = g.Epoch
			}
			var members []string
			if *followers != "" {
				members = strings.Split(*followers, ",")
			}
			result, err = manager.Place(ctx, rivulet.PlacementPlan{ID: *id, Group: *group, Primary: *primary, Followers: members, ExpectedEpoch: observed, Policy: policy, AllowWeaken: *weaken})
		case "resume-placement":
			result, err = manager.ResumePlacement(ctx, *id)
		case "balance":
			if *interval < 0 {
				return fmt.Errorf("negative interval")
			}
			for {
				attempt, finish := context.WithTimeout(root, *timeout)
				result, err = manager.Balance(attempt, rivulet.BalanceOptions{MaxMoves: *moves})
				finish()
				if err != nil || *interval == 0 {
					break
				}
				if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
					return err
				}
				select {
				case <-root.Done():
					return root.Err()
				case <-time.After(*interval):
				}
			}
		case "switch":
			if *epoch == 0 {
				return fmt.Errorf("switch requires observed -epoch")
			}
			result, err = manager.Switch(ctx, *group, *epoch, 0)
		case "resume-switch":
			result, err = manager.ResumeSwitch(ctx, *group)
		case "rejoin":
			result, err = manager.Rejoin(ctx, *id, *group, *node)
		}
	}
	if err != nil {
		if result != nil {
			_ = json.NewEncoder(os.Stdout).Encode(result)
		}
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
func runAgent(ctx context.Context, path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	config, err := profile.DecodeAgent(file)
	_ = file.Close()
	if err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(config.Address)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if config.Certificate == "" && (host != "localhost" && (ip == nil || !ip.IsLoopback())) {
		return fmt.Errorf("remote agent listeners require TLS")
	}
	if (config.Certificate == "") != (config.Key == "") {
		return fmt.Errorf("certificate and key required together")
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	agent, cleanup, err := profile.OpenAgent(ctx, config, executable)
	if err != nil {
		return err
	}
	defer cleanup()
	defer agent.Close()
	listener, err := net.Listen("tcp", config.Address)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{Handler: agent.Handler(), ReadHeaderTimeout: 5 * time.Second}
	done := make(chan error, 1)
	go func() {
		var e error
		if config.Certificate != "" {
			e = server.ServeTLS(listener, config.Certificate, config.Key)
		} else {
			e = server.Serve(listener)
		}
		done <- e
	}()
	fmt.Println("node agent listening:", listener.Addr())
	select {
	case err = <-done:
		if err != http.ErrServerClosed {
			return err
		}
	case <-ctx.Done():
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return server.Shutdown(cleanupCtx)
}
