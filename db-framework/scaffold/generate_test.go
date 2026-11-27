package scaffold_test

import (
	"dbplan/framework/scaffold"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestGeneratedIndependentProjects(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, profile := range []string{"kv", "graph"} {
		t.Run(profile, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), profile)
			if err := scaffold.Generate(scaffold.Options{Root: root, Output: out, Profile: profile}); err != nil {
				t.Fatal(err)
			}
			// This consumer is outside the framework module. It must be able to
			// implement protocols and name public return types without internal imports.
			publicAPI := `package main
import("context";"github.com/koleter/rivulet";"dbplan/framework";"dbplan/framework/api";"dbplan/framework/model";"dbplan/framework/model/kv";txn "dbplan/framework/transaction")
type customProtocol struct{}
func(customProtocol)Name()string{return "custom"}
func(customProtocol)Execute(ctx context.Context,c txn.Coordinator,r api.Request)(api.Record,error){return c.Execute(ctx,r)}
var _ txn.Protocol=customProtocol{}
func replicaAPI(f *framework.Framework)framework.Replica{return f.Replica("default","local")}
type wrappedTransport struct{framework.Transport}
func(w wrappedTransport)Replica(e framework.Endpoint,s string)framework.RemoteReplica{return w.Transport.Replica(e,s)}
var _ framework.Transport=wrappedTransport{}
var _ framework.Database=(*framework.Client)(nil)
var _ framework.ModelDatabase=(*framework.Client)(nil)
var _ model.Keyer=kv.Model{}
var _ model.NamedKeyer=(*model.Catalog)(nil)
func catalogAPI()(*model.Catalog,error){return model.NewCatalog(model.CatalogOptions{Default:"kv",Models:[]model.Registration{{Name:"kv",Plugin:kv.Model{}}}})}
func serverAPI(o framework.Options)(*framework.Server,error){return framework.NewServer(framework.ServerOptions{NodeID:"local",Options:o})}
func clientAPI(o framework.ClientOptions)(*framework.Client,error){return framework.NewClient(o)}
func metadataAPI(o framework.Options)(rivulet.Topology,error){return framework.TopologyFromOptions(o)}
func rejoinAPI(c *framework.Client)(*framework.RejoinBackend,error){return framework.NewRejoinBackend(framework.RejoinBackendOptions{Client:c})}
func managerAPI(o framework.ManagerOptions)(*framework.Manager,error){return framework.NewManager(o)}
var _ framework.StartupPolicy=framework.MaintenanceStartup{}
var _ framework.StartupPolicy=framework.StrictStartup{}
var _ rivulet.ManagementOwnership=rivulet.FileOwnership{}
`
			if err := os.WriteFile(filepath.Join(out, "public_api_test.go"), []byte(publicAPI), 0644); err != nil {
				t.Fatal(err)
			}
			for _, args := range [][]string{{"mod", "tidy"}, {"test", "./..."}} {
				c := exec.Command("go", args...)
				c.Dir = out
				c.Env = append(os.Environ(), "GOWORK=off")
				if b, err := c.CombinedOutput(); err != nil {
					t.Fatalf("generated project: %v %s", err, b)
				}
			}
			if profile == "kv" {
				c := exec.Command("go", "run", ".")
				c.Dir = out
				c.Env = append(os.Environ(), "GOWORK=off")
				if b, err := c.CombinedOutput(); err != nil {
					t.Fatalf("generated KV run: %v %s", err, b)
				}
			}
			if err := scaffold.Generate(scaffold.Options{Root: root, Output: out, Profile: profile}); err == nil {
				t.Fatal("overwrote project")
			}
		})
	}
}
