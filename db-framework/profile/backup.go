package profile

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"dbplan/framework"
	core "dbplan/framework/api"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

// RestoreConfig is applied only to an empty replica, in a new topology epoch.
// The durable archive receipt makes restarting with the same config idempotent.
type RestoreConfig struct {
	Path     string `json:"path"`
	MaxBytes int64  `json:"max_bytes,omitempty"`
}

func backupIdentity(c Config) string {
	return core.Digest([]string{"profile-format-1", c.Profile, c.Modules.Model, c.Modules.Language, c.Modules.Session, c.MySQL.Database})
}
func openRestore(c Config) (*framework.Backup, error) {
	if c.Restore == nil {
		return nil, nil
	}
	backup, err := framework.OpenBackup(c.Restore.Path, c.Restore.MaxBytes)
	if err != nil {
		return nil, err
	}
	m := backup.Manifest
	if m.Identity != backupIdentity(c) {
		return nil, fmt.Errorf("backup profile/model/database identity differs")
	}
	var groups []string
	journal := "kv"
	if c.Cluster == nil {
		groups = []string{"kv"}
	} else {
		journal = c.Cluster.JournalShard
		for _, s := range c.Cluster.Shards {
			groups = append(groups, s.ID)
		}
	}
	sort.Strings(groups)
	actual := append([]string(nil), m.Groups...)
	sort.Strings(actual)
	if m.JournalShard != journal || core.Digest(groups) != core.Digest(actual) {
		return nil, fmt.Errorf("backup shard domain differs")
	}
	return backup, nil
}

// Backup writes a private temporary file, verifies the streamed seal, syncs it,
// and publishes without overwriting an existing artifact.
func (c *Control) Backup(ctx context.Context, path string, o framework.BackupOptions) (framework.BackupManifest, error) {
	owned, release, err := rivulet.AcquireManagement(ctx, c.Ownership)
	if err != nil {
		return framework.BackupManifest{}, err
	}
	defer release()
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".dbplan-backup-*")
	if err != nil {
		return framework.BackupManifest{}, err
	}
	defer os.Remove(file.Name())
	manifest, backupErr := c.Client.Backup(owned, o, file)
	if backupErr == nil {
		backupErr = file.Sync()
	}
	closeErr := file.Close()
	if backupErr != nil {
		return manifest, backupErr
	}
	if closeErr != nil {
		return manifest, closeErr
	}
	// Link is an atomic no-replace publish on the same filesystem.
	if err = os.Link(file.Name(), path); err != nil {
		return manifest, err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return manifest, err
	}
	defer directory.Close()
	return manifest, directory.Sync()
}
func (r *Runtime) restoreOptions(o *framework.Options) error {
	o.BackupIdentity = backupIdentity(r.config)
	backup, err := openRestore(r.config)
	if err != nil {
		return err
	}
	r.restore = backup
	if backup == nil {
		return nil
	}
	if r.config.Cluster == nil {
		epoch, ok := backup.Epoch("kv")
		if !ok || epoch == ^uint64(0) {
			return fmt.Errorf("backup epoch overflow")
		}
		o.Shards[0].Epoch = epoch + 1
	}
	for i := range o.Nodes {
		if o.LocalNodeID == "" || o.Nodes[i].ID == o.LocalNodeID {
			o.Nodes[i].OpenArchive = func(group string) (replication.Archive, io.ReadCloser, error) { return backup.Archive(group) }
		}
	}
	return nil
}

// 只清理备份时已存在的会话与同一备份屏障，不会关闭恢复后新建的会话。
func (r *Runtime) finishRestore(ctx context.Context, client *framework.Client) error {
	if r.restore == nil {
		return nil
	}
	m := r.restore.Manifest
	for _, id := range m.SnapshotIDs {
		if err := client.CloseSnapshot(ctx, id); err != nil {
			return err
		}
	}
	state, err := core.Call(ctx, client.Backend(m.JournalShard), core.Command{Op: "snapshot_building"})
	if err != nil {
		return err
	}
	if state.Snapshot != nil && state.Snapshot.State == "maintenance" && state.Snapshot.ID == m.BarrierID {
		return client.EndMaintenance(ctx, m.BarrierID)
	}
	return nil
}
