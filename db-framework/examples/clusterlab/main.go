// clusterlab 在一个进程内启动多个独立节点，通过真实 TCP 和 MySQL 驱动走完整链路。
// 这样只需连接一个调试器，就能跟入前端、事务协调、复制及集群管理代码。
package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"dbplan/framework"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"dbplan/framework/profile"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

type options struct {
	Dir, Scenario string
	Step, Keep    bool
}
type lab struct {
	restore string
	dir     string
	configs []profile.Config
	nodes   []*profile.Runtime
	ports   []net.Listener
	control *profile.Control
	manager *framework.Manager
	db      *sql.DB
	keys    map[string]string
	step    bool
	input   *bufio.Reader
}

func main() {
	var o options
	flag.StringVar(&o.Dir, "dir", "", "空的工作目录；省略则使用临时目录")
	flag.StringVar(&o.Scenario, "scenario", "all", "transaction、placement、backup 或 all")
	flag.BoolVar(&o.Step, "step", false, "每个阶段按回车后继续，便于设置断点")
	flag.BoolVar(&o.Keep, "keep", false, "保留数据和生成的配置文件")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, o); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run(ctx context.Context, o options) error {
	if o.Scenario != "all" && o.Scenario != "transaction" && o.Scenario != "placement" && o.Scenario != "backup" {
		return fmt.Errorf("unknown scenario %q", o.Scenario)
	}
	dir := o.Dir
	var err error
	if dir == "" {
		dir, err = os.MkdirTemp("", "dbplan-clusterlab-")
		if err != nil {
			return err
		}
	} else {
		if err = os.MkdirAll(dir, 0700); err != nil {
			return err
		}
		files, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		if len(files) != 0 {
			return fmt.Errorf("Demo 工作目录必须为空；已有数据不会被覆盖")
		}
	}
	l := &lab{dir: dir, step: o.Step, input: bufio.NewReader(os.Stdin)}
	defer func() {
		l.close()
		if !o.Keep && o.Dir == "" {
			_ = os.RemoveAll(dir)
		}
	}()
	fmt.Println("工作目录:", dir)
	if err = l.bootstrap(ctx); err != nil {
		return err
	}
	if err = l.transactions(ctx); err != nil {
		return err
	}
	if o.Scenario == "all" || o.Scenario == "placement" {
		if err = l.placements(ctx); err != nil {
			return err
		}
		if err = l.balance(ctx); err != nil {
			return err
		}
	}
	if o.Scenario == "all" || o.Scenario == "backup" {
		if err = l.backupRestore(ctx); err != nil {
			return err
		}
	}
	return l.showTopology(ctx, "最终拓扑")
}
func (l *lab) checkpoint(title string) error {
	fmt.Println("\n===", title, "===")
	if l.step {
		fmt.Print("在调试器设置断点后按回车继续：")
		_, err := l.input.ReadString('\n')
		return err
	}
	return nil
}
func (l *lab) bootstrap(ctx context.Context) error {
	if err := l.checkpoint("1. 配置装配与四节点启动"); err != nil {
		return err
	}
	// 先预留全部 RPC 端口，避免随机端口重复；每个节点启动前才释放自己的端口。
	var nodes []profile.ClusterNode
	for i := 1; i <= 4; i++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		l.ports = append(l.ports, listener)
		nodes = append(nodes, profile.ClusterNode{ID: fmt.Sprintf("n%d", i), Endpoint: "http://" + listener.Addr().String()})
	}
	shards := []profile.ClusterShard{{ID: "a", Primary: "n1", Followers: []string{"n2"}, Epoch: 1, AckCount: 1}, {ID: "b", Primary: "n2", Followers: []string{"n3"}, Epoch: 1, AckCount: 1}, {ID: "c", Primary: "n3", Followers: []string{"n1"}, Epoch: 1, AckCount: 1}}
	for i, node := range nodes {
		// 调试时所有节点会一起暂停，因此请求、复制和元数据发现预算统一放宽。
		clusterConfig := profile.ClusterConfig{Node: node.ID, Address: l.ports[i].Addr().String(), Nodes: nodes, Shards: shards, JournalShard: "a", TopologyPath: filepath.Join(l.dir, "control", "topology.state"), ReplicationTimeoutMillis: 1800000, RPC: profile.RPCConfig{Token: "local-clusterlab-rpc-token", RequestTimeoutMillis: 1800000}}
		config := profile.Config{Version: 1, Profile: "mysql-kv", Storage: profile.StorageConfig{Mode: "disk", Module: "bolt", Path: filepath.Join(l.dir, node.ID)}, Transactions: profile.TransactionConfig{Enabled: true}, MySQL: profile.MySQLConfig{Address: "127.0.0.1:0", User: "app", Database: "app", CommandTimeoutMillis: 1800000}, Cluster: &clusterConfig}
		if l.restore != "" {
			config.Restore = &profile.RestoreConfig{Path: l.restore}
		}
		l.configs = append(l.configs, config)
		raw, err := json.MarshalIndent(config, "", "  ")
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(l.dir, node.ID+".json"), raw, 0600); err != nil {
			return err
		}
	}
	var err error
	l.control, err = profile.OpenControl(l.configs[0], nil)
	if err != nil {
		return err
	}
	// 初始化只执行一次。之后的启动读取持久拓扑，不会用旧配置覆盖新主和 epoch。
	if err = l.control.Initialize(ctx); err != nil {
		return err
	}
	for i, config := range l.configs {
		_ = l.ports[i].Close()
		runtime, err := profile.New(config, nil)
		if err != nil {
			return err
		}
		l.nodes = append(l.nodes, runtime)
		if err = runtime.Start(ctx); err != nil {
			return err
		}
		fmt.Printf("%s MySQL=%s RPC=%s\n", config.Cluster.Node, runtime.Address(), config.Cluster.Nodes[i].Endpoint)
	}
	for {
		ready := true
		for _, node := range l.nodes {
			ready = ready && node.Ready()
		}
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	l.manager, err = l.control.PlacementManager(nil, replication.TransferOptions{MaxBytes: 64 << 20})
	if err != nil {
		return err
	}
	clientConfig := mysql.NewConfig()
	clientConfig.Net = "tcp"
	clientConfig.Addr = l.nodes[1].Address()
	clientConfig.User = "app"
	clientConfig.DBName = "app"
	l.db, err = sql.Open("mysql", clientConfig.FormatDSN())
	if err != nil {
		return err
	}
	if err = l.db.PingContext(ctx); err != nil {
		return err
	}
	// 选择三个确定落在不同分片的键，保证事务演示真的跨分片。
	router, _ := routing.New([]string{"a", "b", "c"})
	l.keys = map[string]string{}
	for i := 0; len(l.keys) < 3; i++ {
		key := fmt.Sprintf("demo-key-%d", i)
		l.keys[router.Route(kv.Key("app", key))] = key
	}
	return l.showTopology(ctx, "启动后的拓扑（n4 尚未承载数据副本）")
}
func (l *lab) transactions(ctx context.Context) error {
	if err := l.checkpoint("2. MySQL → SQL 计划 → 跨分片事务 → 复制"); err != nil {
		return err
	}
	// 建议断点：session/kv.Session.Execute、Framework.Execute、Stored.apply。
	// 客户端连接的是 n2，但实际写入会按键路由到 a/b/c 的不同主节点。
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, group := range []string{"a", "b", "c"} {
		if _, err = tx.ExecContext(ctx, "INSERT INTO kv (`key`,value) VALUES (?,?)", l.keys[group], "committed-"+group); err != nil {
			return err
		}
	}
	// COMMIT 才提交会话暂存的修改；协调者在日志主分片 a 所在节点。
	if err = tx.Commit(); err != nil {
		return err
	}
	for _, group := range []string{"a", "b", "c"} {
		value, err := l.value(ctx, l.keys[group])
		if err != nil {
			return err
		}
		fmt.Printf("shard=%s key=%s value=%s\n", group, l.keys[group], value)
	}
	rolledBack, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err = rolledBack.ExecContext(ctx, "UPDATE kv SET value='must-not-appear' WHERE `key`=?", l.keys["a"]); err != nil {
		_ = rolledBack.Rollback()
		return err
	}
	if err = rolledBack.Rollback(); err != nil {
		return err
	}
	value, err := l.value(ctx, l.keys["a"])
	if err != nil {
		return err
	}
	if value != "committed-a" {
		return fmt.Errorf("rollback changed committed value")
	}
	return nil
}
func (l *lab) placements(ctx context.Context) error {
	for _, step := range []struct {
		id, title, primary string
		followers          []string
	}{
		{"expand-a", "3. 扩容：增加 n4 为 a 的副本", "n1", []string{"n2", "n4"}},
		{"move-a", "4. 迁移：把 a 的主节点交给 n4", "n4", []string{"n1", "n2"}},
		{"shrink-a", "5. 缩容：移除 a 在 n1 上的副本", "n4", []string{"n2"}},
	} {
		if err := l.checkpoint(step.title); err != nil {
			return err
		}
		topology, err := l.control.Store.Snapshot(ctx)
		if err != nil {
			return err
		}
		g := topology.Groups["a"]
		// 建议断点：PlacementController.Resume 与 PlacementBackend 的各阶段。
		// 观察 Stage 从 copying → freezing → cutover → published → done。
		plan := rivulet.PlacementPlan{ID: step.id, Group: "a", Primary: step.primary, Followers: step.followers, ExpectedEpoch: g.Epoch, Policy: *g.Policy}
		op, err := l.manager.Place(ctx, plan)
		if err != nil {
			return fmt.Errorf("placement %s stopped at %s: %w", step.id, op.Stage, err)
		}
		// 分片 ID 和键路由保持不变，改变的是该分片在物理节点上的位置。
		value, err := l.value(ctx, l.keys["a"])
		if err != nil {
			return err
		}
		if value != "committed-a" {
			return fmt.Errorf("placement lost data")
		}
		if err = l.showTopology(ctx, step.id+" 完成"); err != nil {
			return err
		}
	}
	return nil
}
func (l *lab) balance(ctx context.Context) error {
	if err := l.checkpoint("6. 自动均衡：生成有界计划并复用同一迁移流程"); err != nil {
		return err
	}
	// 可在 rivulet.PlanBalance 查看评分和候选计划；规划器本身不执行 I/O。
	// 显式给 n1 两倍容量权重，便于在本例中观察到实际迁移，而非空计划。
	ops, err := l.manager.Balance(ctx, rivulet.BalanceOptions{MaxMoves: 2, Weights: map[string]float64{"n1": 2}})
	if err != nil {
		return err
	}
	fmt.Println("本轮完成迁移数:", len(ops))
	for _, group := range []string{"a", "b", "c"} {
		value, err := l.value(ctx, l.keys[group])
		if err != nil {
			return err
		}
		if value != "committed-"+group {
			return fmt.Errorf("balance lost data")
		}
	}
	return nil
}
func (l *lab) value(ctx context.Context, key string) (string, error) {
	var value string
	err := l.db.QueryRowContext(ctx, "SELECT value FROM kv WHERE `key`=?", key).Scan(&value)
	return value, err
}
func (l *lab) showTopology(ctx context.Context, title string) error {
	topology, err := l.control.Store.Snapshot(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("%s revision=%d\n", title, topology.Revision)
	var ids []string
	for id := range topology.Groups {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		g := topology.Groups[id]
		fmt.Printf("  shard=%s epoch=%d primary=%s followers=%v\n", id, g.Epoch, g.Primary, g.Followers)
	}
	return nil
}
func (l *lab) close() {
	if l.db != nil {
		_ = l.db.Close()
	}
	for _, node := range l.nodes {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = node.Close(ctx)
		cancel()
	}
	for _, listener := range l.ports {
		_ = listener.Close()
	}
	if l.control != nil {
		_ = l.control.Close()
	}
}

// backupRestore 可单独作为断点入口，观察持久屏障、tar 校验和新 epoch 恢复。
func (l *lab) backupRestore(ctx context.Context) error {
	if err := l.checkpoint("7. 一致性备份 → 新目录恢复 → 重启验证"); err != nil {
		return err
	}
	path := filepath.Join(l.dir, "cluster.tar")
	manifest, err := l.control.Backup(ctx, path, framework.BackupOptions{Transfer: replication.TransferOptions{MaxBytes: 64 << 20}, MaxBytes: 128 << 20})
	if err != nil {
		return err
	}
	fmt.Printf("备份已校验并原子发布: %s，分片=%v\n", path, manifest.Groups)
	destination := &lab{dir: filepath.Join(l.dir, "restored"), restore: path, input: l.input}
	if err = os.MkdirAll(destination.dir, 0700); err != nil {
		return err
	}
	defer destination.close()
	// 源集群继续运行。新集群使用独立端口、目录和拓扑；初始化为备份之后的新 epoch。
	if err = destination.bootstrap(ctx); err != nil {
		return err
	}
	for _, group := range []string{"a", "b", "c"} {
		value, e := destination.value(ctx, l.keys[group])
		if e != nil {
			return e
		}
		if value != "committed-"+group {
			return fmt.Errorf("restored data differs")
		}
	}
	if _, err = destination.db.ExecContext(ctx, "UPDATE kv SET value='after-restore' WHERE `key`=?", l.keys["a"]); err != nil {
		return err
	}
	// 保留 restore 配置重启主节点，持久收据必须避免再次安装旧状态。
	cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = destination.nodes[0].Close(cleanup)
	cancel()
	if err != nil {
		return err
	}
	node, err := profile.New(destination.configs[0], nil)
	if err != nil {
		return err
	}
	destination.nodes[0] = node
	if err = node.Start(ctx); err != nil {
		return err
	}
	for !node.Ready() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	value, err := destination.value(ctx, l.keys["a"])
	if err != nil {
		return err
	}
	if value != "after-restore" {
		return fmt.Errorf("restart rewound restored data")
	}
	fmt.Println("恢复、恢复后写入及主节点重启均验证通过。")
	return nil
}
