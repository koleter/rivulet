// Package scaffold generates independent Go database projects with Options in
// source. It creates no runtime configuration files and never overwrites a dir.
package scaffold

import (
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"strconv"
)

type Options struct{ Root, Output, Profile string }

var profiles = map[string]bool{"kv": true, "sql": true, "redis": true, "graph": true, "document": true, "objectdb": true, "objectstore": true, "filesystem": true}

func Generate(o Options) error {
	if !profiles[o.Profile] || o.Output == "" || o.Root == "" {
		return fmt.Errorf("root, output and a supported profile required")
	}
	root, err := filepath.Abs(o.Root)
	if err != nil {
		return err
	}
	if _, err = os.Stat(filepath.Join(root, "db-framework", "go.mod")); err != nil {
		return err
	}
	if _, err = os.Stat(o.Output); !os.IsNotExist(err) {
		return fmt.Errorf("output exists or is inaccessible")
	}
	mod := fmt.Sprintf("module generated.local/%s\n\ngo 1.25.0\n\nrequire dbplan/framework v0.0.0\n", o.Profile)
	for _, name := range []string{"db-framework", "db-storage", "rivulet"} {
		b, err := os.ReadFile(filepath.Join(root, name, "go.mod"))
		if err != nil {
			return err
		}
		var module string
		if _, err = fmt.Sscanf(string(b), "module %s", &module); err != nil {
			return err
		}
		mod += fmt.Sprintf("\nreplace %s => %s\n", module, strconv.Quote(filepath.Join(root, name)))
	}
	model := `package main
import "dbplan/framework/model/kv"
var databaseModel = kv.Model{}
`
	if o.Profile != "kv" {
		model = fmt.Sprintf(`package main
import(core "dbplan/framework/api";"dbplan/framework/model")
type selectedModel struct{}
func(selectedModel)Name()string{return %q}
func(selectedModel)Plan(string,[]model.Write,model.Router)(core.Request,error){return core.Request{},core.E(core.Unsupported,%q)}
var databaseModel model.Plugin=selectedModel{}
`, o.Profile, o.Profile+" model is not implemented; add model semantics and its protocol here")
	}
	main := `package main
import("context";"fmt";"os";"dbplan/framework";"dbplan/framework/model";"github.com/koleter/rivulet/replication";"dbplan/framework/policy/routing";"dbplan/storage";txn "dbplan/framework/transaction")
func options()framework.Options{
 router,_:=routing.New([]string{"default"})
 return framework.Options{Model:databaseModel,Router:router,JournalShard:"default",Transactions:txn.Options{Local:true},Nodes:[]framework.NodeOptions{{ID:"local",OpenEngine:func(string)(storage.Engine,error){return storage.NewMemory(),nil}}},Shards:[]framework.ShardOptions{{ID:"default",Primary:"local",Epoch:1,AckPolicy:replication.Count(0),AckCondition:replication.Received{}}}}
}
func run()error{f,err:=framework.New(options());if err!=nil{return err};ctx:=context.Background();if err=f.Start(ctx);err!=nil{return err};defer f.Close();r,err:=f.Write(ctx,"example",[]model.Write{{Namespace:"example",Key:"key",Value:[]byte("value")}});if err!=nil{return err};fmt.Println(r.State);return nil}
func main(){if err:=run();err!=nil{fmt.Fprintln(os.Stderr,err);os.Exit(1)}}
`
	files := map[string]string{
		"go.mod":       mod,
		"main.go":      main,
		"model.go":     model,
		"README.md":    fmt.Sprintf(readmeChinese, o.Profile),
		"README.en.md": fmt.Sprintf(readmeEnglish, o.Profile),
	}
	// Format and validate generated Go before creating the target directory.
	for name, content := range files {
		if filepath.Ext(name) == ".go" {
			formatted, err := format.Source([]byte(content))
			if err != nil {
				return err
			}
			files[name] = string(formatted)
		}
	}
	if err = os.MkdirAll(filepath.Dir(o.Output), 0755); err != nil {
		return err
	}
	if err = os.Mkdir(o.Output, 0755); err != nil {
		return err
	}
	for name, content := range files {
		if err = os.WriteFile(filepath.Join(o.Output, name), []byte(content), 0644); err != nil {
			return err
		}
	}
	return nil
}
