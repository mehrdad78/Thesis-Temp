package pbft_all

import (
	"blockEmulator/message"
	"blockEmulator/params"
	"encoding/json"
	"log"
)

func (p *PbftConsensusNode) handleAEROMigration(content []byte) {
	update := new(message.AEROMigrationUpdate)
	if err := json.Unmarshal(content, update); err != nil {
		log.Printf("[AERO] S%dN%d failed to decode migration update: %v", p.ShardID, p.NodeID, err)
		return
	}
	applied := params.ApplyAEROMigrations(update.Migrations)
	p.pl.Plog.Printf("S%dN%d : applied %d AERO migration prefix mappings\n", p.ShardID, p.NodeID, applied)
}
