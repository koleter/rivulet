package framework

import "dbplan/cluster"

// ClusterTarget exposes the replica's shared cluster role/status contract.
// Custom services can provide their own cluster.Target as before.
func ClusterTarget(n Replica) cluster.Target { return n }
