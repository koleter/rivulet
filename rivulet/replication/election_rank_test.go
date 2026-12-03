package replication

import (
	"github.com/koleter/rivulet"
	"testing"
)

func TestElectionRankUsesDurableLogNotCampaignEpoch(t *testing.T) {
	n := &Node{options: Options{ID: "local"}, image: diskImage{LogMetadata: LogMetadata{Epoch: 50, Role: rivulet.Follower}, Base: 100, BaseEpoch: 8}, persisted: 100, election: &electionState{cfg: electionConfig{ElectionOptions: ElectionOptions{Priority: 10}}, observed: map[string]ElectionProbe{}}}
	n.election.observed["other"] = ElectionProbe{Epoch: 1000, LastLogEpoch: 7, LastLogIndex: 10000}
	if n.rankLocked() != 0 {
		t.Fatal("inflated campaign epoch outranked a newer log")
	}
	n.election.observed["other"] = ElectionProbe{Epoch: 9, LastLogEpoch: 9, LastLogIndex: 90}
	if n.rankLocked() != 1 {
		t.Fatal("newer log term must win over log length")
	}
	n.election.observed["other"] = ElectionProbe{Epoch: 9, LastLogEpoch: 8, LastLogIndex: 101}
	if n.rankLocked() != 1 {
		t.Fatal("longer log must win within same log term")
	}
	n.election.observed["other"] = ElectionProbe{Epoch: 9, LastLogEpoch: 8, LastLogIndex: 100, Priority: 20}
	if n.rankLocked() != 0 {
		t.Fatal("lower configured preference unexpectedly won")
	}
}

func TestQuorumPolicyCountsPrimaryExactlyOnce(t *testing.T) {
	for _, voters := range []int{1, 2, 3, 4, 5, 6} {
		ids := []string{}
		acks := map[string]Receipt{}
		for i := 0; i < voters-1; i++ {
			id := string(rune('a' + i))
			ids = append(ids, id)
		}
		needed := voters / 2
		for i := 0; i < needed; i++ {
			if (Quorum{}).Satisfied(ids, acks, Durable{}, 1) {
				t.Fatalf("%d voters accepted fewer than majority", voters)
			}
			id := ids[i]
			acks[id] = Receipt{ID: id, Durable: 1, Committed: 1}
		}
		if !(Quorum{}).Satisfied(ids, acks, Durable{}, 1) {
			t.Fatalf("%d voters rejected majority", voters)
		}
	}
}

func TestOldTermLogCannotCommitByReplicaCountAlone(t *testing.T) {
	cfg := configurationID("g", []string{"p", "a", "b"})
	n := &Node{options: Options{ID: "p", Group: "g", LogStore: NewMemoryLog()}, image: diskImage{Version: 3, LogMetadata: LogMetadata{ID: "p", Group: "g", Epoch: 2, Role: rivulet.Primary, ConsensusConfig: cfg, VotedFor: "p"}}, election: &electionState{cfg: electionConfig{Voters: []string{"p", "a", "b"}}, match: map[string]uint64{}}}
	if err := n.persist(); err != nil {
		t.Fatal(err)
	}
	old := Entry{LSN: 1, Epoch: 1, Noop: true}
	old.Digest = entryDigest(old)
	n.appendEntries([]Entry{old})
	if err := n.persist(); err != nil {
		t.Fatal(err)
	}
	n.election.match["a"] = 1
	if err := n.advanceConsensusCommitLocked(); err != nil {
		t.Fatal(err)
	}
	if n.image.Commit != 0 {
		t.Fatal("old-term entry committed by counting replicas")
	}
	current := Entry{LSN: 2, Epoch: 2, Previous: old.Digest, Noop: true}
	current.Digest = entryDigest(current)
	n.appendEntries([]Entry{current})
	if err := n.persist(); err != nil {
		t.Fatal(err)
	}
	n.election.match["a"] = 2
	if err := n.advanceConsensusCommitLocked(); err != nil {
		t.Fatal(err)
	}
	if n.image.Commit != 2 || n.persistedMeta.Commit != 2 {
		t.Fatal("current-term barrier did not commit prefix")
	}
}
