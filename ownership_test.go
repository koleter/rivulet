//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly

package rivulet_test

import (
	"bufio"
	"context"
	"fmt"
	"github.com/koleter/rivulet"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestOwnershipProcessHelper(t *testing.T) {
	if os.Getenv("DBPLAN_OWNER_HELPER") != "1" {
		return
	}
	release, err := (rivulet.FileOwnership{Path: os.Getenv("DBPLAN_OWNER_PATH")}).Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	fmt.Println("LOCKED")
	for {
		time.Sleep(time.Hour)
	}
}
func TestManagementOwnershipReleasedAfterProcessKill(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owner.lock")
	cmd := exec.Command(os.Args[0], "-test.run=^TestOwnershipProcessHelper$")
	cmd.Env = append(os.Environ(), "DBPLAN_OWNER_HELPER=1", "DBPLAN_OWNER_PATH="+path)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || line != "LOCKED\n" {
		t.Fatal(line, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if release, err := (rivulet.FileOwnership{Path: path}).Acquire(ctx); err == nil {
		_ = release()
		t.Fatal("concurrent writer admitted")
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	release, err := (rivulet.FileOwnership{Path: path}).Acquire(ctx)
	if err != nil {
		t.Fatal("dead owner retained lock", err)
	}
	_ = release()
	_ = release()
}
