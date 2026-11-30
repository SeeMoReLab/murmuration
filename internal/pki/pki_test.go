package pki

import (
	"bytes"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGenerateThenLoadRoundTrips(t *testing.T) {
	dir := t.TempDir()
	nodes := []int32{0, 1, 2, 3}
	if _, _, err := Generate(dir, nodes, 3, false); err != nil {
		t.Fatal(err)
	}
	reg, err := Load(dir, nodes, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(reg.Nodes) != 4 || len(reg.Clients) != 3 {
		t.Fatalf("got %d node / %d client keys, want 4 / 3", len(reg.Nodes), len(reg.Clients))
	}

	// Each private key must match the public key everyone else holds.
	for _, id := range nodes {
		priv, err := LoadNodeKey(dir, id)
		if err != nil {
			t.Fatal(err)
		}
		if pub, _ := reg.Node(id); !bytes.Equal(priv.Public().(ed25519.PublicKey), pub) {
			t.Fatalf("node %d: private key does not match its registered public key", id)
		}
	}
	for i := 0; i < 3; i++ {
		priv, err := LoadClientKey(dir, i)
		if err != nil {
			t.Fatal(err)
		}
		if pub, _ := reg.Client(ClientID(i)); !bytes.Equal(priv.Public().(ed25519.PublicKey), pub) {
			t.Fatalf("%s: private key does not match its registered public key", ClientID(i))
		}
	}

	// Private keys are readable by their owner only.
	info, err := os.Stat(filepath.Join(dir, "nodes", "node-0.key"))
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Fatalf("node private key mode = %o, want 600", mode)
	}
}

// TestGenerateKeepsExistingKeys: without force, Generate only fills in the
// missing pairs, so growing the cluster leaves every distributed key intact;
// force still regenerates everything.
func TestGenerateKeepsExistingKeys(t *testing.T) {
	dir := t.TempDir()
	if created, kept, err := Generate(dir, []int32{0}, 1, false); err != nil || created != 2 || kept != 0 {
		t.Fatalf("first Generate: created=%d kept=%d err=%v, want 2/0/nil", created, kept, err)
	}
	nodePub := filepath.Join(dir, "public", "node-0.pub")
	clientPub := filepath.Join(dir, "public", "client-0.pub")
	nodeBefore, _ := os.ReadFile(nodePub)
	clientBefore, _ := os.ReadFile(clientPub)

	// Grow to 2 nodes and 3 clients: 3 new pairs, the original 2 kept.
	created, kept, err := Generate(dir, []int32{0, 1}, 3, false)
	if err != nil || created != 3 || kept != 2 {
		t.Fatalf("growing Generate: created=%d kept=%d err=%v, want 3/2/nil", created, kept, err)
	}
	if after, _ := os.ReadFile(nodePub); !bytes.Equal(nodeBefore, after) {
		t.Fatalf("node-0.pub changed; existing keys must be kept")
	}
	if after, _ := os.ReadFile(clientPub); !bytes.Equal(clientBefore, after) {
		t.Fatalf("client-0.pub changed; existing keys must be kept")
	}
	if _, err := Load(dir, []int32{0, 1}, 3); err != nil {
		t.Fatalf("Load after growing: %v", err)
	}

	// Idempotent: a second identical run creates nothing.
	if created, kept, err := Generate(dir, []int32{0, 1}, 3, false); err != nil || created != 0 || kept != 5 {
		t.Fatalf("repeat Generate: created=%d kept=%d err=%v, want 0/5/nil", created, kept, err)
	}

	if _, _, err := Generate(dir, []int32{0, 1}, 3, true); err != nil {
		t.Fatalf("Generate with force: %v", err)
	}
	if after, _ := os.ReadFile(nodePub); bytes.Equal(nodeBefore, after) {
		t.Fatalf("force should have regenerated the key")
	}
}

// TestGenerateRefusesHalfPair: a .pub without its .key (or vice versa) is a
// broken pair; Generate refuses without writing anything, rather than
// silently replacing a public key other parties may already hold.
func TestGenerateRefusesHalfPair(t *testing.T) {
	dir := t.TempDir()
	if _, _, err := Generate(dir, []int32{0}, 1, false); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "clients", "client-0.key")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Generate(dir, []int32{0, 1}, 1, false); err == nil || !strings.Contains(err.Error(), "-force") {
		t.Fatalf("Generate over a half pair should refuse, got: %v", err)
	}
	// Nothing written: node-1 (which would otherwise be created) must not exist.
	if _, err := os.Stat(filepath.Join(dir, "public", "node-1.pub")); err == nil {
		t.Fatalf("a refused Generate must not write any key")
	}
}

func TestLoadFailsOnMissingKey(t *testing.T) {
	dir := t.TempDir()
	if _, _, err := Generate(dir, []int32{0, 1}, 1, false); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "public", "node-1.pub")); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir, []int32{0, 1}, 1); err == nil || !strings.Contains(err.Error(), "cmd/pki") {
		t.Fatalf("Load with a missing key should fail pointing at cmd/pki, got: %v", err)
	}
	// Asking for more clients than were generated is the same failure.
	if _, err := Load(dir, []int32{0}, 2); err == nil {
		t.Fatalf("Load of an ungenerated client key should fail")
	}
}
