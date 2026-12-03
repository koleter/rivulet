// Command policies executes each supported runtime ACK policy over TCP and
// verifies that a minority cannot acknowledge writes or serve strong reads.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/examples/internal/demoutil"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
)

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "rivulet-policies-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	policies := []r.AckPolicy{r.Quorum{}, r.Count(1), r.All{}, r.Fixed{Nodes: []string{"n2", "n3"}, Required: 1}, r.Fixed{Nodes: []string{"n2", "n3"}}}
	for i, policy := range policies {
		if err = exercise(ctx, demoutil.ClusterOptions{Directory: filepath.Join(dir, fmt.Sprint(i)), Groups: []string{"counter"}, AckPolicy: policy}); err != nil {
			return fmt.Errorf("%s: %w", policy.Name(), err)
		}
	}
	// Targets choose where log payload travels; control messages still reach all
	// voters. This deliberately uses a subset, including a majority.
	if err = exercise(ctx, demoutil.ClusterOptions{Directory: filepath.Join(dir, "targets"), Groups: []string{"counter"}, Targets: []string{"n1", "n2"}, AckPolicy: r.Quorum{}}); err != nil {
		return err
	}
	if err = exercise(ctx, demoutil.ClusterOptions{Directory: filepath.Join(dir, "wait"), Groups: []string{"counter"}, TimeoutPolicy: r.Wait{}}); err != nil {
		return err
	}
	// Unsupported low-level knobs are rejected by the public runtime constructor.
	for i, o := range []r.Options{{AckCondition: r.Received{}}, {AckCondition: r.Applied{}}, {TimeoutPolicy: r.Degrade{To: r.Count(0)}}, {RejoinID: "raw-rejoin"}, {Role: rivulet.Maintenance}} {
		o.ID = "guard"
		o.Group = "guard"
		log, e := r.OpenFileLog(r.FileLogOptions{Path: filepath.Join(dir, fmt.Sprintf("guard-%d.wal", i))})
		if e != nil {
			return e
		}
		o.LogStore = log
		o.NewStateMachine = counter.New
		if n, e := r.New(o); e == nil {
			_ = n.Close()
			return fmt.Errorf("runtime accepted unsafe legacy option")
		}
		if e = log.Close(); e != nil {
			return e
		}
	}
	// These public helpers describe lower-level contracts; they do not enable
	// cascading replication or non-durable ACKs in an elected running group.
	for _, topology := range []r.Topology{r.Direct{}, r.Cascading{}} {
		links, e := topology.Links("n1", []string{"n2", "n3"})
		if e != nil {
			return e
		}
		fmt.Printf("link-planner=%T links=%v\n", topology, links)
	}
	receipt := r.Receipt{ID: "n2", Received: 10, Durable: 10, Committed: 10, Applied: 10}
	for _, condition := range []r.Condition{r.Received{}, r.Durable{}, r.Applied{}} {
		if !condition.Met(receipt, 10) {
			return fmt.Errorf("condition example failed")
		}
		fmt.Printf("receipt-condition=%s met=true disk=%v\n", condition.Name(), condition.NeedsDisk())
	}
	priority := r.Priority{Candidates: []string{"n2", "n3"}, Required: 1}
	if err = priority.Validate(priority.Candidates); err != nil {
		return err
	}
	if !priority.Satisfied(nil, map[string]r.Receipt{"n2": receipt}, r.Durable{}, 10) {
		return fmt.Errorf("priority receipt example failed")
	}
	fmt.Println("runtime-guards=checked (durable ACK, no downgrade, no raw recovery tickets)")
	return nil
}

func exercise(ctx context.Context, o demoutil.ClusterOptions) error {
	c, err := demoutil.StartCluster(o)
	if err != nil {
		return err
	}
	defer c.Close()
	p, s, err := c.Primary(ctx, "counter")
	if err != nil {
		return err
	}
	b, _ := json.Marshal(counter.Command{ID: "one", Delta: 42})
	if _, err = p.Execute(ctx, b); err != nil {
		return err
	}
	result, err := p.Query(ctx, []byte("value"))
	if err != nil {
		return err
	}
	var value counter.Result
	if err = json.Unmarshal(result.Data, &value); err != nil || value.Value != 42 {
		return fmt.Errorf("confirmed value: %s %v", result.Data, err)
	}
	for _, id := range c.IDs {
		if id != s.ID {
			c.Stop(id)
		}
	}
	short, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	_, writeErr := p.Execute(short, b)
	cancel()
	if writeErr == nil {
		return fmt.Errorf("minority confirmed write")
	}
	short, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
	_, readErr := p.Query(short, []byte("value"))
	cancel()
	if readErr == nil {
		return fmt.Errorf("minority served strong read")
	}
	name := "quorum"
	if o.AckPolicy != nil {
		name = o.AckPolicy.Name()
	}
	fmt.Printf("policy=%s targets=%v value=42 minority-write=rejected minority-read=rejected\n", name, o.Targets)
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
