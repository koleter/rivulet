package framework

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	core "dbplan/framework/api"
	"dbplan/framework/backupformat"
	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
)

type BackupOptions = backupformat.Options
type BackupManifest struct {
	Format                                               int
	CreatedUTC, Identity, Model, JournalShard, BarrierID string
	Groups, SnapshotIDs                                  []string
}
type backupSeal struct {
	Checksum string
	Shards   int
	Bytes    int64
}
type BackupService interface {
	ExportBackup(context.Context, BackupOptions, io.Writer) error
}
type backupCounter struct {
	writer     io.Writer
	ctx        context.Context
	max, total int64
}

func (w *backupCounter) Write(b []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if w.max > 0 && int64(len(b)) > w.max-w.total {
		return 0, r.ErrTransferBudget
	}
	n, err := w.writer.Write(b)
	w.total += int64(n)
	return n, err
}
func backupFile(group string) string {
	return "shards/" + hex.EncodeToString([]byte(group)) + ".archive"
}
func writeTarEntry(tw *tar.Writer, name string, b []byte) error {
	if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: int64(len(b)), Typeflag: tar.TypeReg}); err != nil {
		return err
	}
	_, err := tw.Write(b)
	return err
}
func (c *Client) backupPrimary(ctx context.Context, group string) (RemoteReplica, error) {
	route := c.shards[group]
	for _, e := range c.endpoints(group) {
		node := c.options.Transport.Replica(e, group)
		s, err := node.Status(ctx)
		if err == nil && s.Available && s.Role == r.Primary && s.ID == e.ID && s.Group == group && (route.Epoch == 0 || route.Epoch == s.Epoch) && (route.Primary == "" || route.Primary == e.ID) {
			return node, nil
		}
	}
	return nil, core.E(core.Unavailable, "backup primary unavailable for %s", group)
}
func (f *Framework) ExportBackup(ctx context.Context, o BackupOptions, output io.Writer) (err error) {
	if err = o.Transfer.Validate(); err != nil {
		return err
	}
	if o.MaxBytes < 0 {
		return fmt.Errorf("invalid backup byte budget")
	}
	if err = rivulet.CheckOwnership(ctx); err != nil {
		return err
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	barrier := "backup:" + hex.EncodeToString(nonce[:])
	// 跨分片备份先完成已有决定，再建立持久写屏障；会话暂存写入不进入备份。
	if err = f.BeginMaintenance(ctx, barrier); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), controlTimeout(f.options.ControlTimeout))
		defer cancel()
		endErr := f.EndMaintenance(cleanup, barrier)
		if err == nil {
			err = endErr
		}
	}()
	client, err := f.Client()
	if err != nil {
		return err
	}
	client, err = client.Refresh(ctx)
	if err != nil {
		return err
	}
	manifest := BackupManifest{Format: 1, CreatedUTC: time.Now().UTC().Format(time.RFC3339Nano), Identity: f.options.BackupIdentity, Model: f.options.Model.Name(), JournalShard: f.options.JournalShard, BarrierID: barrier}
	for id := range client.shards {
		manifest.Groups = append(manifest.Groups, id)
	}
	sort.Strings(manifest.Groups)
	active, err := core.Call(ctx, client.Backend(f.options.JournalShard), core.Command{Op: "active_snapshots"})
	if err != nil {
		return err
	}
	for _, snap := range active.Snapshots {
		manifest.SnapshotIDs = append(manifest.SnapshotIDs, snap.ID)
	}
	sort.Strings(manifest.SnapshotIDs)
	writer := &backupCounter{writer: output, ctx: ctx, max: o.MaxBytes}
	tw := tar.NewWriter(writer)
	hash := sha256.New()
	var bytes int64
	b, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if err = writeTarEntry(tw, "manifest.json", b); err != nil {
		return err
	}
	_, _ = hash.Write(b)
	bytes += int64(len(b))
	for _, group := range manifest.Groups {
		if err = rivulet.CheckOwnership(ctx); err != nil {
			return err
		}
		node, err := client.backupPrimary(ctx, group)
		if err != nil {
			return err
		}
		source, ok := node.(r.RecoveryArchiver)
		if !ok {
			return fmt.Errorf("backup source lacks streaming archives")
		}
		archive, reader, err := source.OpenRecoveryArchive(ctx, nil, o.Transfer)
		if err != nil {
			return err
		}
		if archive.Group != group || archive.Anchor != nil {
			_ = reader.Close()
			return fmt.Errorf("unexpected backup archive identity")
		}
		if err = r.ValidateArchive(archive, o.Transfer); err != nil {
			_ = reader.Close()
			return err
		}
		header, err := json.Marshal(archive)
		if err != nil {
			_ = reader.Close()
			return err
		}
		header = append(header, '\n')
		if err = tw.WriteHeader(&tar.Header{Name: backupFile(group), Mode: 0600, Typeflag: tar.TypeReg, Size: int64(len(header)) + archive.Checkpoint.Size}); err != nil {
			_ = reader.Close()
			return err
		}
		if _, err = io.MultiWriter(tw, hash).Write(header); err != nil {
			_ = reader.Close()
			return err
		}
		bytes += int64(len(header))
		copied, copyErr := io.CopyBuffer(io.MultiWriter(tw, hash), r.PaceReader(ctx, reader, o.Transfer), make([]byte, 64<<10))
		closeErr := reader.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		if copied != archive.Checkpoint.Size {
			return fmt.Errorf("backup archive truncated")
		}
		bytes += copied
	}
	seal, err := json.Marshal(backupSeal{Checksum: hex.EncodeToString(hash.Sum(nil)), Shards: len(manifest.Groups), Bytes: bytes})
	if err != nil {
		return err
	}
	if err = writeTarEntry(tw, "seal.json", seal); err != nil {
		return err
	}
	return tw.Close()
}

type backupIndex struct {
	Archive r.Archive
	Offset  int64
}
type Backup struct {
	Manifest BackupManifest
	Path     string
	shards   map[string]backupIndex
}

func (b *Backup) Archive(group string) (r.Archive, io.ReadCloser, error) {
	index, ok := b.shards[group]
	if !ok {
		return r.Archive{}, nil, fmt.Errorf("backup shard missing")
	}
	file, err := os.Open(b.Path)
	if err != nil {
		return r.Archive{}, nil, err
	}
	return index.Archive, struct {
		io.Reader
		io.Closer
	}{io.NewSectionReader(file, index.Offset, index.Archive.Checkpoint.Size), file}, nil
}
func (b *Backup) Epoch(group string) (uint64, bool) {
	index, ok := b.shards[group]
	return index.Archive.Epoch, ok
}

// OpenBackup verifies the complete seal and all shard checksums before exposing
// seekable raw state. A truncated backup never reaches replica installation.
func OpenBackup(path string, maxBytes int64) (*Backup, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if maxBytes > 0 && stat.Size() > maxBytes {
		return nil, r.ErrTransferBudget
	}
	backup, err := scanBackup(file, func() (int64, error) { return file.Seek(0, io.SeekCurrent) })
	if err != nil {
		return nil, err
	}
	backup.Path = path
	return backup, nil
}
func ValidateBackupStream(reader io.Reader) (BackupManifest, error) {
	backup, err := scanBackup(reader, nil)
	if err != nil {
		return BackupManifest{}, err
	}
	return backup.Manifest, nil
}
func scanBackup(reader io.Reader, position func() (int64, error)) (*Backup, error) {
	tr := tar.NewReader(reader)
	first, err := tr.Next()
	if err != nil {
		return nil, err
	}
	if first.Name != "manifest.json" || first.Typeflag != tar.TypeReg || first.Size > 1<<20 {
		return nil, fmt.Errorf("invalid backup manifest entry")
	}
	b, err := io.ReadAll(tr)
	if err != nil {
		return nil, err
	}
	backup := &Backup{shards: map[string]backupIndex{}}
	if err = json.Unmarshal(b, &backup.Manifest); err != nil {
		return nil, err
	}
	m := backup.Manifest
	if m.Format != 1 || m.Model == "" || m.JournalShard == "" || len(m.Groups) == 0 || len(m.Groups) > 1024 || len(m.SnapshotIDs) > 128 || len(m.BarrierID) < 8 || len(m.BarrierID) > 128 {
		return nil, fmt.Errorf("invalid backup manifest")
	}
	groups := map[string]bool{}
	for _, id := range m.Groups {
		if id == "" || groups[id] {
			return nil, fmt.Errorf("duplicate/invalid backup shard")
		}
		groups[id] = true
	}
	if !groups[m.JournalShard] {
		return nil, fmt.Errorf("backup journal missing")
	}
	hash := sha256.New()
	_, _ = hash.Write(b)
	bytes := int64(len(b))
	for {
		header, err := tr.Next()
		if err != nil {
			return nil, fmt.Errorf("backup missing seal: %w", err)
		}
		if header.Typeflag != tar.TypeReg {
			return nil, fmt.Errorf("unexpected backup entry type")
		}
		if header.Name == "seal.json" {
			if header.Size > 4096 {
				return nil, fmt.Errorf("backup seal too large")
			}
			sealBytes, err := io.ReadAll(tr)
			if err != nil {
				return nil, err
			}
			var seal backupSeal
			if err = json.Unmarshal(sealBytes, &seal); err != nil {
				return nil, err
			}
			if seal.Shards != len(m.Groups) || len(backup.shards) != len(m.Groups) || seal.Bytes != bytes || seal.Checksum != hex.EncodeToString(hash.Sum(nil)) {
				return nil, fmt.Errorf("backup seal checksum/count differs")
			}
			if _, err = tr.Next(); err != io.EOF {
				return nil, fmt.Errorf("unexpected entries after backup seal")
			}
			var extra [1]byte
			if n, err := reader.Read(extra[:]); n != 0 || err != io.EOF {
				return nil, fmt.Errorf("unexpected trailing backup data")
			}
			return backup, nil
		}
		start := int64(0)
		if position != nil {
			start, err = position()
			if err != nil {
				return nil, err
			}
		}
		buffer := bufio.NewReaderSize(tr, 32<<10)
		line, err := buffer.ReadSlice('\n')
		if err != nil {
			return nil, err
		}
		var archive r.Archive
		if err = json.Unmarshal(line, &archive); err != nil {
			return nil, err
		}
		if err = r.ValidateArchive(archive, r.TransferOptions{}); err != nil {
			return nil, err
		}
		if archive.Anchor != nil || !groups[archive.Group] || header.Name != backupFile(archive.Group) || header.Size != int64(len(line))+archive.Checkpoint.Size {
			return nil, fmt.Errorf("backup archive framing differs")
		}
		if _, ok := backup.shards[archive.Group]; ok {
			return nil, fmt.Errorf("duplicate backup data")
		}
		_, _ = hash.Write(line)
		bytes += int64(len(line))
		shardHash := sha256.New()
		copied, err := io.CopyN(io.MultiWriter(hash, shardHash), buffer, archive.Checkpoint.Size)
		if err != nil {
			return nil, err
		}
		bytes += copied
		if hex.EncodeToString(shardHash.Sum(nil)) != archive.Checkpoint.Checksum {
			return nil, fmt.Errorf("backup shard checksum differs")
		}
		backup.shards[archive.Group] = backupIndex{Archive: archive, Offset: start + int64(len(line))}
	}
}
func (c *Client) Backup(ctx context.Context, o BackupOptions, writer io.Writer) (BackupManifest, error) {
	view, err := c.Refresh(ctx)
	if err != nil {
		return BackupManifest{}, err
	}
	owner, err := view.owner(ctx)
	if err != nil {
		return BackupManifest{}, err
	}
	service, ok := owner.(BackupService)
	if !ok {
		return BackupManifest{}, core.E(core.Unsupported, "backup transport unavailable")
	}
	// Validate while receiving without holding the full image in memory.
	pipeReader, pipeWriter := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := service.ExportBackup(ctx, o, io.MultiWriter(writer, pipeWriter))
		_ = pipeWriter.CloseWithError(err)
		done <- err
	}()
	manifest, readErr := ValidateBackupStream(pipeReader)
	_ = pipeReader.CloseWithError(readErr)
	writeErr := <-done
	if readErr != nil {
		return manifest, readErr
	}
	return manifest, writeErr
}
