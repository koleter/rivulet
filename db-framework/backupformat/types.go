// Package backupformat contains wire options shared by backup coordinators and transports.
package backupformat

import "dbplan/cluster/replication"

type Options struct {
	Transfer replication.TransferOptions `json:"transfer"`
	MaxBytes int64                       `json:"max_bytes,omitempty"`
}
