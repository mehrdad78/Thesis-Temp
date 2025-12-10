package supervisor

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"sync"
	"crypto/sha256"
	"encoding/binary"

	"blockEmulator/message"
	"blockEmulator/params"
	"blockEmulator/supervisor/committee"
)

func hashAddressToShard(addr string) uint64 {
	if addr == "" {
		return 0
	}
	h := sha256.Sum256([]byte(addr))
	num := binary.BigEndian.Uint64(h[:8])
	return num % uint64(params.ShardNum)
}

// AEROStateCollector aggregates per-shard cross/intra-shard stats each epoch.
type AEROStateCollector struct {
	mu sync.Mutex

	cstx map[uint64]float64 // cross-shard tx count
	istx map[uint64]float64 // intra-shard tx count

	blockCounter int
	epochIndex   int
	supervisor *Supervisor

	client *AeroClient
}
func ensureDir(p string) error { return os.MkdirAll(p, 0o755) }

func appendLine(path string, line string) {
    f, _ := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
    defer f.Close()
    f.WriteString(line)
    if len(line) == 0 || line[len(line)-1] != '\n' {
        f.WriteString("\n")
    }
}


// NewAEROStateCollector returns an initialized collector.
func NewAEROStateCollector(sv *Supervisor, client *AeroClient) *AEROStateCollector {
	return &AEROStateCollector{
		cstx:       make(map[uint64]float64),
		istx:       make(map[uint64]float64),
		client:     client,
		supervisor: sv,
	}
}


// Update is called for each block from a shard leader.
func (a *AEROStateCollector) Update(bim *message.BlockInfoMsg) {
	a.mu.Lock()
	defer a.mu.Unlock()

	shardID := bim.SenderShardID

	// Cross-shard transactions (Relay1 + Relay2)
	relay1 := float64(len(bim.Relay1Txs))
	relay2 := float64(len(bim.Relay2Txs))
	cross := (relay1 + relay2) / 2.0 // same rule as in AERO paper

	// Intra-shard transactions
	intra := float64(len(bim.InnerShardTxs))

	a.cstx[shardID] += cross
	a.istx[shardID] += intra
	    // --- record per-shard transaction matrix for Figure 5 ---
    outDir := filepath.Join("results", "AERO")
    _ = ensureDir(outDir)
    txMatrixPath := filepath.Join(outDir, "tx_matrix_epoch.csv")
    f, _ := os.OpenFile(txMatrixPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
    defer f.Close()
    // record all Relay1Txs and Relay2Txs (cross-shard transactions)
for _, tx := range bim.Relay1Txs {
    toShard := hashAddressToShard(string(tx.Recipient))
    fmt.Fprintf(f, "%d,%d,%d,%d\n", a.epochIndex, bim.SenderShardID, toShard, 1)
}
for _, tx := range bim.Relay2Txs {
    toShard := hashAddressToShard(string(tx.Recipient))
    fmt.Fprintf(f, "%d,%d,%d,%d\n", a.epochIndex, bim.SenderShardID, toShard, 1)
}




	a.blockCounter++

	if a.blockCounter >= 1 {
		a.epochIndex++
		a.sendState()
		a.cstx = make(map[uint64]float64)
		a.istx = make(map[uint64]float64)
		a.blockCounter = 0
	}
}

// computeVariance implements Eq. 12 from AERO paper.
func (a *AEROStateCollector) computeVariance(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum, mean, sqSum float64
	for _, v := range values {
		sum += v
	}
	mean = sum / float64(len(values))
	for _, v := range values {
		diff := v - mean
		sqSum += diff * diff
	}
	return sqSum / float64(len(values))
}

// sendState aggregates metrics and sends JSON to the Python RL agent.
func (a *AEROStateCollector) sendState() {
	numShards := params.ShardNum
	perShard := make(map[string]any)
	cstxList := make([]float64, 0, numShards)
	totalCSTX := 0.0
	totalISTX := 0.0

	for sid := uint64(0); sid < uint64(numShards); sid++ {
		c := a.cstx[sid]
		i := a.istx[sid]
		cstxList = append(cstxList, c)
		totalCSTX += c
		totalISTX += i
		perShard[fmt.Sprintf("%d", sid)] = map[string]any{
			"cstx": c,
			"istx": i,
		}
	}

	u_t := totalCSTX / math.Max(totalCSTX+totalISTX, 1)
	v_t := a.computeVariance(cstxList)

	outDir := filepath.Join("results", "AERO")
	_ = ensureDir(outDir)
	appendLine(filepath.Join(outDir, "metrics.csv"),
		fmt.Sprintf("%d,%.6f,%.6f", a.epochIndex, u_t, v_t))

	state := map[string]any{
		"type":       "state",
		"epoch":      a.epochIndex,
		"num_shards": numShards,
		"u_t":        u_t,
		"v_t":        v_t,
		"per_shard":  perShard,
	}

	log.Printf("[AERO] Epoch %d: sending state u_t=%.4f v_t=%.4f", a.epochIndex, u_t, v_t)

	if a.client == nil {
		log.Println("[AERO] client not initialized, skipping agent communication")
		return
	}

	// === send state to agent and get action ===
	action, err := a.client.RequestAction(state)
	if err != nil {
		log.Println("[AERO] failed to send state:", err)
		return
	}

	j, _ := json.MarshalIndent(action, "", "  ")
	log.Println("[AERO] agent responded:", string(j))

	// === Apply migrations returned by agent ===
	if migs, ok := action["migrations"].([]interface{}); ok && len(migs) > 0 {
		var parsed []params.AEROMigration
		for _, m := range migs {
			mb, _ := json.Marshal(m)
			var mm params.AEROMigration
			if err := json.Unmarshal(mb, &mm); err == nil {
				parsed = append(parsed, mm)
			}
		}


		if len(parsed) > 0 {
			log.Printf("[AERO] Applying %d migration(s)...", len(parsed))
			// ✅ FIX 1: Access committee via the Supervisor, not via a.client
			if relayCom, ok := a.supervisor.comMod.(*committee.RelayCommitteeModule); ok {
				relayCom.ApplyMigrations(parsed)
			} else {
				log.Println("[AERO] Committee type not RelayCommitteeModule — skipping ApplyMigrations()")
			}
		}
	}
}
