// pki generates the cluster's public-key infrastructure: a key pair for every
// node in the config and for pki.total_clients clients (one per node).
// Existing key pairs are kept; only missing ones are created.
//
// Usage:
//
//	go run ./cmd/pki -config cluster_config/config.yaml           # add missing keys, keep existing ones
//	go run ./cmd/pki -config cluster_config/config.yaml -force    # regenerate everything
//
// Output (under pki.dir, default "keys"):
//
//	public/   node-<id>.pub, client-<i>.pub   every public key — distribute to all parties
//	nodes/    node-<id>.key                   each node's private key — give node <id> only its own
//	clients/  client-<i>.key                  each client's private key
package main

import (
	"flag"
	"log"

	"murmuration/internal/config"
	"murmuration/internal/pki"
)

func main() {
	configPath := flag.String("config", "cluster_config/config.yaml", "cluster config (node ids, pki.dir, pki.total_clients)")
	force := flag.Bool("force", false, "regenerate every key pair, including existing ones (invalidates every party's copy of the PKI)")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	created, kept, err := pki.Generate(cfg.PKI.Dir, cfg.NodeIDs(), cfg.PKI.TotalClients, *force)
	if err != nil {
		log.Fatalf("generate PKI: %v", err)
	}
	log.Printf("PKI at %s/ for %d nodes and %d clients: created %d, kept %d key pairs (public keys in %s/public)",
		cfg.PKI.Dir, len(cfg.Nodes), cfg.PKI.TotalClients, created, kept, cfg.PKI.Dir)
}
