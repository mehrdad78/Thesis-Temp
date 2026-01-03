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
	
	// Convergence detection fields
	metricHistory      []MetricSnapshot    // history of (u_t, v_t) values
	convergenceWindow  int                 // window size to check convergence (default 10)
	convergenceThresh  float64             // change threshold (default 2.0)
	stepsWithoutChange int                 // counter for epochs without significant change
	hasConverged       bool                // flag indicating convergence detected
}

// MetricSnapshot stores u_t and v_t at a given epoch
type MetricSnapshot struct {
	Epoch int
	U_t   float64
	V_t   float64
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
        cstx:               make(map[uint64]float64),
        istx:               make(map[uint64]float64),
        client:             client,
        supervisor:         sv,
        metricHistory:      make([]MetricSnapshot, 0),
        convergenceWindow:  10,    // default: check last 10 epochs
        convergenceThresh:  2.0,   // default: change threshold
        stepsWithoutChange: 0,
        hasConverged:       false,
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
        
        // Check for convergence after sending state
        if a.checkConvergence() {
            log.Printf("[AERO] ⚠️ CONVERGENCE DETECTED: Metrics stable for %d epochs", a.convergenceWindow)
            log.Printf("[AERO] Signaling simulator to stop...")
            a.triggerStop()
        }
        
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

// checkConvergence checks if u_t and v_t have changed less than threshold over the last N epochs
func (a *AEROStateCollector) checkConvergence() bool {
    // Need at least convergenceWindow epochs to check
    if len(a.metricHistory) < a.convergenceWindow {
        return false
    }
    
    // Get the last convergenceWindow snapshots
    start := len(a.metricHistory) - a.convergenceWindow
    history := a.metricHistory[start:]
    
    // Calculate max change in u_t and v_t across the window
    maxChangeU := 0.0
    maxChangeV := 0.0
    
    for i := 1; i < len(history); i++ {
        changeU := math.Abs(history[i].U_t - history[i-1].U_t)
        changeV := math.Abs(history[i].V_t - history[i-1].V_t)
        
        if changeU > maxChangeU {
            maxChangeU = changeU
        }
        if changeV > maxChangeV {
            maxChangeV = changeV
        }
    }
    
    // Check if both metrics are stable (change less than threshold)
    isConverged := maxChangeU < a.convergenceThresh && maxChangeV < a.convergenceThresh
    
    if isConverged {
        log.Printf("[AERO] Last %d epochs - Max ΔU_t=%.6f, Max ΔV_t=%.6f (threshold=%.2f)", 
            a.convergenceWindow, maxChangeU, maxChangeV, a.convergenceThresh)
    }
    
    return isConverged
}

// triggerStop signals the supervisor to stop the simulator
func (a *AEROStateCollector) triggerStop() {
    if a.supervisor != nil && a.supervisor.Ss != nil {
        // Set stop signal by incrementing gap enough times
        for i := 0; i < int(a.supervisor.ChainConfig.ShardNums)*3; i++ {
            a.supervisor.Ss.StopGap_Inc()
        }
        log.Printf("[AERO] Stop signal sent to supervisor")
    }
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

    // Store metric snapshot for convergence tracking
    snapshot := MetricSnapshot{
        Epoch: a.epochIndex,
        U_t:   u_t,
        V_t:   v_t,
    }
    a.metricHistory = append(a.metricHistory, snapshot)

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
