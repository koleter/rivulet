package framework

import "github.com/koleter/rivulet"

// ClusterTarget exposes the replica's shared cluster role/status contract.
// Custom services can provide their own rivulet.Target as before.
func ClusterTarget(n Replica) rivulet.Target { return n }
