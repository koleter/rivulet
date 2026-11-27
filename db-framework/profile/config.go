// Package profile assembles registered modules from a locally validated config.
package profile

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
)

type StorageConfig struct {
	Mode   string `json:"mode"`
	Module string `json:"module,omitempty"`
	Path   string `json:"path,omitempty"`
}
type TransactionConfig struct {
	Enabled bool   `json:"enabled"`
	Module  string `json:"module,omitempty"`
}
type Modules struct {
	Model    string `json:"model"`
	Language string `json:"language"`
	Session  string `json:"session"`
	Frontend string `json:"frontend"`
}
type MySQLConfig struct {
	Address              string `json:"address"`
	User                 string `json:"user"`
	Password             string `json:"password"`
	Database             string `json:"database"`
	CommandTimeoutMillis int    `json:"command_timeout_ms,omitempty"`
}
type Config struct {
	Version      int               `json:"version"`
	Profile      string            `json:"profile"`
	Storage      StorageConfig     `json:"storage"`
	Transactions TransactionConfig `json:"transactions"`
	Modules      Modules           `json:"modules,omitempty"`
	MySQL        MySQLConfig       `json:"mysql"`
	Restore      *RestoreConfig    `json:"restore,omitempty"`
	Cluster      *ClusterConfig    `json:"cluster,omitempty"`
}

func Decode(r io.Reader) (Config, error) {
	var c Config
	b, err := io.ReadAll(io.LimitReader(r, 64*1024+1))
	if err != nil {
		return c, err
	}
	if len(b) > 64*1024 {
		return c, fmt.Errorf("config exceeds 64 KiB")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return c, fmt.Errorf("expected exactly one JSON config object")
	}
	return c, nil
}
func (c *Config) defaults() error {
	if c.Version != 1 {
		return fmt.Errorf("config version must be 1")
	}
	if c.Profile == "" {
		c.Profile = "mysql-kv"
	}
	switch c.Storage.Mode {
	case "memory":
		if c.Storage.Module == "" {
			c.Storage.Module = "memory"
		}
		if c.Storage.Path != "" {
			return fmt.Errorf("memory storage must not specify a disk path")
		}
	case "disk":
		if c.Storage.Module == "" {
			c.Storage.Module = "bolt"
		}
		if c.Storage.Path == "" {
			return fmt.Errorf("disk storage path required")
		}
	default:
		return fmt.Errorf("storage mode must be memory or disk")
	}
	if c.Transactions.Module == "" {
		c.Transactions.Module = "none"
		if c.Transactions.Enabled {
			c.Transactions.Module = "native"
		}
	}
	if !c.Transactions.Enabled && c.Transactions.Module != "none" {
		return fmt.Errorf("disabled transactions require module none")
	}
	if c.Transactions.Enabled && c.Transactions.Module == "none" {
		return fmt.Errorf("enabled transactions require a transaction module")
	}
	if c.MySQL.Address == "" {
		c.MySQL.Address = "127.0.0.1:3307"
	}
	host, port, err := net.SplitHostPort(c.MySQL.Address)
	if err != nil {
		return fmt.Errorf("invalid MySQL address: %w", err)
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 0 || p > 65535 {
		return fmt.Errorf("MySQL port must be 0..65535")
	}
	// This first frontend has native-password authentication and no TLS. Its
	// configured listener is deliberately local until a TLS module is supplied.
	ip := net.ParseIP(host)
	if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("this MySQL frontend requires a loopback address")
	}
	if c.MySQL.User == "" {
		return fmt.Errorf("MySQL user required")
	}
	if c.MySQL.CommandTimeoutMillis < 0 || c.MySQL.CommandTimeoutMillis > 3600000 {
		return fmt.Errorf("command_timeout_ms must be 0..3600000")
	}
	if c.MySQL.Database == "" {
		c.MySQL.Database = "app"
	}
	if len(c.MySQL.Database) > 64 || strings.IndexFunc(c.MySQL.Database, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_')
	}) >= 0 {
		return fmt.Errorf("database must contain 1..64 ASCII letters, digits or underscores")
	}
	if c.Restore != nil && (c.Restore.Path == "" || c.Restore.MaxBytes < 0) {
		return fmt.Errorf("restore path and nonnegative budget required")
	}
	if c.Cluster != nil {
		return c.Cluster.validate()
	}
	return nil
}
