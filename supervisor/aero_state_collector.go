package supervisor

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"blockEmulator/core"
	"blockEmulator/message"
	"blockEmulator/params"
	"blockEmulator/utils"
)

type matrixKey struct {
	src uint64
	dst uint64
}

type prefixWindowStats struct {
	Prefix       string
	Shard        uint64
	CSTX         float64
	ISTX         float64
	Total        float64
	Outgoing     float64
	Incoming     float64
	TargetCounts map[uint64]float64
}

// AEROStateCollector aggregates per-shard and per-prefix stats over a full AERO epoch.
type AEROStateCollector struct {
	mu sync.Mutex

	cstx        map[uint64]float64
	istx        map[uint64]float64
	sourceLoads map[uint64]float64
	blockCounts map[uint64]int

	prefixStats     map[string]*prefixWindowStats
	prevPrefixStats map[string]map[string]float64
	txMatrix        map[matrixKey]float64

	blockCounter   int
	blocksPerEpoch int
	epochIndex     int
	supervisor     *Supervisor
	client         *AeroClient
	runDir         string
	aeroPhase      string
	windowStart    time.Time
	windowEnd      time.Time

	lastMigrationCost    float64
	lastMigrationCount   int
	lastMigratedTx       float64
	pendingMigrations    []params.AEROMigration
	lastMigrationEpoch   map[string]int
	lastMigrationFrom    map[string]uint64
	migrationCooldown    int
	reversalCooldown     int
	maxPendingMigrations int
	emptyEpochCh         chan int

	metricHistory     []MetricSnapshot
	convergenceWindow int
	convergenceThresh float64
}

type MetricSnapshot struct {
	Epoch   int
	U_t     float64
	NormVar float64
}

func ensureDir(p string) error { return os.MkdirAll(p, 0o755) }

func appendLine(path string, line string) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Printf("[AERO] failed to open %s: %v", path, err)
		return
	}
	defer f.Close()
	if _, err := f.WriteString(line); err != nil {
		log.Printf("[AERO] failed to write %s: %v", path, err)
		return
	}
	if len(line) == 0 || line[len(line)-1] != '\n' {
		_, _ = f.WriteString("\n")
	}
}

// gitCommit returns the current HEAD commit hash (short) and whether the working tree is dirty.
func gitCommit() (commit string, dirty bool) {
	out, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		return "unknown", false
	}
	commit = strings.TrimSpace(string(out))
	statOut, err := exec.Command("git", "status", "--porcelain").Output()
	if err == nil {
		dirty = len(strings.TrimSpace(string(statOut))) > 0
	}
	return commit, dirty
}

// checkpointSHA256 computes the hex SHA-256 of a file, or returns "" on error.
func checkpointSHA256(path string) string {
	if path == "" {
		return ""
	}
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}

func NewAEROStateCollector(sv *Supervisor, client *AeroClient) *AEROStateCollector {
	runName := time.Now().Format("run-20060102-150405")
	if params.AEROExperimentProfile != "" {
		runName = fmt.Sprintf("%s-%s-seed-%d", runName, params.AEROExperimentProfile, params.AEROPPOSeed)
	}
	runDir := filepath.Join("results", "AERO", runName)
	if params.AERORunDir != "" {
		runDir = params.AERORunDir
	} else {
		params.AERORunDir = runDir
	}
	_ = ensureDir(runDir)

	blocksPerEpoch := params.ShardNum * params.AEROBlocksPerShardEpoch
	if blocksPerEpoch <= 0 {
		blocksPerEpoch = params.ShardNum * 10
	}

	// Use config-driven values; fall back to package defaults if zero.
	cooldown := params.AEROMigrationCooldown
	if cooldown <= 0 {
		cooldown = 16
	}
	reversalCD := params.AEROReversalCooldown
	if reversalCD <= 0 {
		reversalCD = 48
	}
	maxPending := params.AEROMaxPendingMigrations
	if maxPending <= 0 {
		maxPending = 8
	}

	a := &AEROStateCollector{
		cstx:                 make(map[uint64]float64),
		istx:                 make(map[uint64]float64),
		sourceLoads:          make(map[uint64]float64),
		blockCounts:          make(map[uint64]int),
		prefixStats:          make(map[string]*prefixWindowStats),
		prevPrefixStats:      make(map[string]map[string]float64),
		txMatrix:             make(map[matrixKey]float64),
		client:               client,
		supervisor:           sv,
		runDir:               runDir,
		aeroPhase:            "idle",
		blocksPerEpoch:       blocksPerEpoch,
		pendingMigrations:    make([]params.AEROMigration, 0),
		lastMigrationEpoch:   make(map[string]int),
		lastMigrationFrom:    make(map[string]uint64),
		migrationCooldown:    cooldown,
		reversalCooldown:     reversalCD,
		maxPendingMigrations: maxPending,
		emptyEpochCh:         make(chan int, 8),
		metricHistory:        make([]MetricSnapshot, 0),
		convergenceWindow:    10,
		convergenceThresh:    0.005,
	}
	a.writeHeaders()
	a.writeRunConfig()
	log.Printf("[AERO] Writing run outputs to %s; blocks_per_epoch=%d cooldown=%d reversal_cd=%d max_pending=%d", runDir, blocksPerEpoch, cooldown, reversalCD, maxPending)
	return a
}

func (a *AEROStateCollector) writeHeaders() {
	appendLine(filepath.Join(a.runDir, "metrics.csv"), "epoch,u_t,norm_var_t,raw_var_t,tps_t,total_tx,migration_cost,migration_count,phase")
	appendLine(filepath.Join(a.runDir, "tx_matrix_epoch.csv"), "epoch,src,dst,count")
	appendLine(filepath.Join(a.runDir, "epoch_shard_stats.csv"), "epoch,shard,block_count,cstx,istx,total")
	appendLine(filepath.Join(a.runDir, "migrations.csv"), "epoch,timestamp,prefix,from,to,prefix_total,cost,status")
}

func (a *AEROStateCollector) writeRunConfig() {
	commit, dirty := gitCommit()

	// Locate the policy checkpoint: prefer CWD/supervisor/, fall back to "./supervisor/"
	checkpointPath := os.Getenv("AERO_CHECKPOINT_PATH")
	if checkpointPath == "" {
		checkpointPath = filepath.Join("supervisor", "aero_plus_policy.pt")
		if cwd, err := os.Getwd(); err == nil {
			candidate := filepath.Join(cwd, "supervisor", "aero_plus_policy.pt")
			if _, statErr := os.Stat(candidate); statErr == nil {
				checkpointPath = candidate
			}
		}
	}
	cksum := checkpointSHA256(checkpointPath)

	importArgs := make([]string, 0)
	if len(os.Args) > 1 {
		importArgs = os.Args[1:]
	}

	cfg := map[string]any{
		"timestamp":                        time.Now().Format(time.RFC3339),
		"shards":                           params.ShardNum,
		"nodes_per_shard":                  params.NodesInShard,
		"consensus_method":                 params.ConsensusMethod,
		"block_interval_ms":                params.Block_Interval,
		"block_size":                       params.MaxBlockSize_global,
		"inject_speed":                     params.InjectSpeed,
		"total_data_size":                  params.TotalDataSize,
		"tx_batch_size":                    params.TxBatchSize,
		"dataset_file":                     params.DatasetFile,
		"aero_mode_enabled":                params.AEROModeEnabled,
		"aero_mode_epochs":                 params.AEROModeEpochs,
		"aero_blocks_per_shard_epoch":      params.AEROBlocksPerShardEpoch,
		"aero_logical_blocks_per_epoch":    a.blocksPerEpoch,
		"aero_top_k_prefixes":              params.AEROTopKPrefixes,
		"aero_migration_cooldown_epochs":   a.migrationCooldown,
		"aero_reversal_cooldown_epochs":    a.reversalCooldown,
		"aero_max_pending_migrations":      a.maxPendingMigrations,
		"aero_min_migration_gain_ratio":    params.AEROMinMigrationGainFraction,
		"aero_min_migration_gain_fraction": params.AEROMinMigrationGainFraction,
		"aero_fast_drain_enabled":          params.AEROFastDrainEnabled,
		"aero_group_prefix_hex_length":     params.AEROGroupPrefixHexLength,
		// Run identity
		"experiment_profile": params.AEROExperimentProfile,
		"git_commit":         commit,
		"git_dirty":          dirty,
		"reward_mode":        params.AERORewardMode,
		"ppo_seed":           params.AEROPPOSeed,
		"checkpoint_path":    checkpointPath,
		"checkpoint_sha256":  cksum,
		"go_launch_args":     importArgs,
		"noop_only":          os.Getenv("AERO_NOOP_ONLY") == "1",
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		log.Printf("[AERO] failed to marshal run config: %v", err)
		return
	}
	if err := os.WriteFile(filepath.Join(a.runDir, "run_config.json"), data, 0o644); err != nil {
		log.Printf("[AERO] failed to write run config: %v", err)
	}
}

func (a *AEROStateCollector) RunDir() string {
	return a.runDir
}

func (a *AEROStateCollector) SetAEROPhase(phase string) {
	phase = strings.ToLower(strings.TrimSpace(phase))
	if phase == "" {
		phase = "idle"
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.aeroPhase = phase
	log.Printf("[AERO] phase=%s", phase)
}

func (a *AEROStateCollector) ResetEmptyEpochSignal() {
	for {
		select {
		case <-a.emptyEpochCh:
		default:
			return
		}
	}
}

func (a *AEROStateCollector) WaitForEmptyEpoch(timeout time.Duration) (int, bool) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case epoch := <-a.emptyEpochCh:
		return epoch, true
	case <-timer.C:
		return 0, false
	}
}

func (a *AEROStateCollector) notifyEmptyEpoch(epoch int) {
	select {
	case a.emptyEpochCh <- epoch:
	default:
	}
}

func (a *AEROStateCollector) TakePendingMigrations() []params.AEROMigration {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.pendingMigrations) == 0 {
		return nil
	}
	migs := append([]params.AEROMigration(nil), a.pendingMigrations...)
	a.pendingMigrations = a.pendingMigrations[:0]
	return migs
}

func (a *AEROStateCollector) RestorePendingMigrations(migs []params.AEROMigration) {
	if len(migs) == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.pendingMigrations = append(migs, a.pendingMigrations...)
}

func normalizePrefix(prefix string) string {
	return params.NormalizeAEROPrefix(prefix)
}

func accountPrefix(addr string) string {
	return params.AEROPrefixFromAddress(addr)
}

func routedShard(addr string) uint64 {
	return utils.PrefixAwareAddr2Shard(addr)
}

func (a *AEROStateCollector) addEndpointStats(addr, other string, cross, outgoing bool, weight float64) {
	prefix := accountPrefix(addr)
	if prefix == "" {
		return
	}
	src := routedShard(addr)
	dst := routedShard(other)

	ps := a.prefixStats[prefix]
	if ps == nil {
		ps = &prefixWindowStats{
			Prefix:       prefix,
			Shard:        src,
			TargetCounts: make(map[uint64]float64),
		}
		a.prefixStats[prefix] = ps
	}
	ps.Shard = src
	ps.Total += weight
	ps.TargetCounts[dst] += weight
	if outgoing {
		ps.Outgoing += weight
	} else {
		ps.Incoming += weight
	}
	if cross {
		ps.CSTX += weight
	} else {
		ps.ISTX += weight
	}
}

func (a *AEROStateCollector) addPrefixTx(tx *core.Transaction, cross bool, weight float64) {
	sender := string(tx.Sender)
	recipient := string(tx.Recipient)
	a.addEndpointStats(sender, recipient, cross, true, weight)
	a.addEndpointStats(recipient, sender, cross, false, weight)
	if a.sourceLoads == nil {
		a.sourceLoads = make(map[uint64]float64)
	}
	a.sourceLoads[routedShard(sender)] += weight
}

func (a *AEROStateCollector) Update(bim *message.BlockInfoMsg) {
	a.mu.Lock()
	defer a.mu.Unlock()

	shardID := bim.SenderShardID
	relay1 := float64(len(bim.Relay1Txs))
	relay2 := float64(len(bim.Relay2Txs))
	cross := (relay1 + relay2) / 2.0
	intra := float64(len(bim.InnerShardTxs))

	a.cstx[shardID] += cross
	a.istx[shardID] += intra
	a.blockCounts[shardID]++
	if bim.BlockBodyLength > 0 {
		if !bim.ProposeTime.IsZero() && (a.windowStart.IsZero() || bim.ProposeTime.Before(a.windowStart)) {
			a.windowStart = bim.ProposeTime
		}
		if !bim.CommitTime.IsZero() && (a.windowEnd.IsZero() || bim.CommitTime.After(a.windowEnd)) {
			a.windowEnd = bim.CommitTime
		}
	}

	for _, tx := range bim.InnerShardTxs {
		a.addPrefixTx(tx, false, 1.0)
		dst := routedShard(string(tx.Recipient))
		a.txMatrix[matrixKey{src: shardID, dst: dst}] += 1
	}
	for _, tx := range bim.Relay1Txs {
		a.addPrefixTx(tx, true, 0.5)
		dst := routedShard(string(tx.Recipient))
		a.txMatrix[matrixKey{src: shardID, dst: dst}] += 1
	}
	for _, tx := range bim.Relay2Txs {
		a.addPrefixTx(tx, true, 0.5)
		dst := routedShard(string(tx.Recipient))
		a.txMatrix[matrixKey{src: shardID, dst: dst}] += 1
	}

	a.blockCounter++
	if a.blockCounter < a.blocksPerEpoch {
		return
	}

	a.epochIndex++
	a.sendState()
	if a.checkConvergence() {
		log.Printf("[AERO] convergence detected over %d AERO epochs; continuing the fixed-size workload", a.convergenceWindow)
	}
	a.rotateWindow()
}

func (a *AEROStateCollector) computeVariance(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum, sqSum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(len(values))
	for _, v := range values {
		diff := v - mean
		sqSum += diff * diff
	}
	return sqSum / float64(len(values))
}

func normalizedVariance(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(len(values))
	if mean <= 0 {
		return 0
	}
	var sqSum float64
	for _, v := range values {
		d := (v - mean) / mean
		sqSum += d * d
	}
	return sqSum / float64(len(values))
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func aeroMinControlTotalTx() float64 {
	threshold := float64(params.TxBatchSize) * 0.05
	if threshold > 500 {
		threshold = 500
	}
	if threshold < 1 {
		threshold = 1
	}
	return threshold
}

func aeroRelayTailTotalTx() float64 {
	threshold := float64(params.TxBatchSize) * 0.15
	if threshold < 500 {
		threshold = 500
	}
	if threshold > 2000 {
		threshold = 2000
	}
	return threshold
}

func classifyAEROMetricPhase(totalCSTX, totalISTX, totalTx float64) string {
	if totalTx <= 0 {
		return "empty"
	}
	if totalISTX == 0 && totalCSTX > 0 && totalTx <= aeroRelayTailTotalTx() {
		return "relay_tail"
	}
	if totalTx < aeroMinControlTotalTx() {
		return "small_tail"
	}
	return "workload"
}

func (a *AEROStateCollector) checkConvergence() bool {
	if len(a.metricHistory) < a.convergenceWindow {
		return false
	}
	start := len(a.metricHistory) - a.convergenceWindow
	history := a.metricHistory[start:]
	maxChangeU := 0.0
	maxChangeV := 0.0
	for i := 1; i < len(history); i++ {
		maxChangeU = math.Max(maxChangeU, math.Abs(history[i].U_t-history[i-1].U_t))
		maxChangeV = math.Max(maxChangeV, math.Abs(history[i].NormVar-history[i-1].NormVar))
	}
	return maxChangeU < a.convergenceThresh && maxChangeV < a.convergenceThresh
}

func (a *AEROStateCollector) sortedPrefixCandidates(totalTx float64, shardLoads map[uint64]float64) []map[string]any {
	type scoredPrefix struct {
		stats          *prefixWindowStats
		target         uint64
		gain           float64
		efficiency     float64
		projectedShare float64
		sourceShare    float64
	}

	meanLoad := totalTx / math.Max(float64(params.ShardNum), 1)
	maxTargetLoad := meanLoad * 1.15
	if maxTargetLoad < 1 {
		maxTargetLoad = 1
	}
	minBenefit := math.Max(1.0, totalTx*params.AEROMinMigrationGainFraction)
	pendingPrefixes := make(map[string]struct{}, len(a.pendingMigrations))
	for _, mig := range a.pendingMigrations {
		pendingPrefixes[normalizePrefix(mig.Prefix)] = struct{}{}
	}
	scored := make([]scoredPrefix, 0, len(a.prefixStats))
	for _, ps := range a.prefixStats {
		if _, pending := pendingPrefixes[ps.Prefix]; pending {
			continue
		}
		if a.migrationOnCooldown(ps.Prefix) {
			continue
		}
		currentCount := ps.TargetCounts[ps.Shard]
		bestTarget := ps.Shard
		bestGain := 0.0
		bestProjectedShare := 0.0
		for sid := uint64(0); sid < uint64(params.ShardNum); sid++ {
			if sid == ps.Shard {
				continue
			}
			if a.migrationWouldReverse(ps.Prefix, sid) {
				continue
			}
			projectedLoad := shardLoads[sid] + 0.5*ps.Total
			if projectedLoad > maxTargetLoad {
				continue
			}
			if !migrationPreservesSourceCapacity(a.sourceLoads, ps, sid) {
				continue
			}
			gain := ps.TargetCounts[sid] - currentCount
			if gain > bestGain {
				bestTarget = sid
				bestGain = gain
				bestProjectedShare = projectedLoad / math.Max(totalTx, 1)
			}
		}
		if bestTarget == ps.Shard || bestGain < minBenefit {
			continue
		}
		scored = append(scored, scoredPrefix{
			stats:          ps,
			target:         bestTarget,
			gain:           bestGain,
			efficiency:     bestGain / math.Max(ps.Total, 1),
			projectedShare: bestProjectedShare,
			sourceShare:    (a.sourceLoads[bestTarget] + ps.Outgoing) / math.Max(totalTx, 1),
		})
	}
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].efficiency == scored[j].efficiency {
			if scored[i].gain == scored[j].gain {
				return scored[i].stats.Total < scored[j].stats.Total
			}
			return scored[i].gain > scored[j].gain
		}
		return scored[i].efficiency > scored[j].efficiency
	})

	limit := params.AEROTopKPrefixes
	if limit <= 0 {
		limit = 16
	}
	if len(scored) < limit {
		limit = len(scored)
	}

	candidates := make([]map[string]any, 0, limit)
	for i := 0; i < limit; i++ {
		candidate := scored[i]
		ps := candidate.stats
		prev := a.prevPrefixStats[ps.Prefix]
		prevCSTX := 0.0
		prevISTX := 0.0
		if prev != nil {
			prevCSTX = prev["cstx"]
			prevISTX = prev["istx"]
		}
		cost := 0.0
		if totalTx > 0 {
			cost = clamp01(ps.Total / totalTx)
		}
		candidates = append(candidates, map[string]any{
			"prefix":             ps.Prefix,
			"current_shard":      ps.Shard,
			"cstx":               ps.CSTX,
			"istx":               ps.ISTX,
			"total":              ps.Total,
			"prev_cstx":          prevCSTX,
			"prev_istx":          prevISTX,
			"best_target":        candidate.target,
			"migration_gain":     candidate.gain,
			"gain_ratio":         clamp01(candidate.gain / math.Max(ps.Total, 1)),
			"target_load":        candidate.projectedShare,
			"target_source_load": candidate.sourceShare,
			"migration_cost":     cost,
		})
	}
	return candidates
}

func migrationPreservesSourceCapacity(sourceLoads map[uint64]float64, ps *prefixWindowStats, target uint64) bool {
	if ps == nil || ps.Outgoing <= 0 || sourceLoads == nil {
		return true
	}
	values := make([]float64, 0, params.ShardNum)
	total := 0.0
	currentMax := 0.0
	for sid := uint64(0); sid < uint64(params.ShardNum); sid++ {
		load := sourceLoads[sid]
		values = append(values, load)
		total += load
		currentMax = math.Max(currentMax, load)
	}
	mean := total / math.Max(float64(len(values)), 1)
	allowedMax := math.Max(currentMax, mean*1.10)
	return sourceLoads[target]+ps.Outgoing <= math.Max(allowedMax, 1)
}

func applyProjectedSourceMove(sourceLoads map[uint64]float64, ps *prefixWindowStats, from, to uint64) {
	if ps == nil || ps.Outgoing <= 0 || sourceLoads == nil {
		return
	}
	sourceLoads[from] = math.Max(0, sourceLoads[from]-ps.Outgoing)
	sourceLoads[to] += ps.Outgoing
}

func (a *AEROStateCollector) migrationOnCooldown(prefix string) bool {
	if a.migrationCooldown <= 0 || a.lastMigrationEpoch == nil {
		return false
	}
	lastEpoch, ok := a.lastMigrationEpoch[normalizePrefix(prefix)]
	return ok && a.epochIndex-lastEpoch <= a.migrationCooldown
}

func (a *AEROStateCollector) migrationWouldReverse(prefix string, target uint64) bool {
	if a.reversalCooldown <= 0 || a.lastMigrationEpoch == nil || a.lastMigrationFrom == nil {
		return false
	}
	prefix = normalizePrefix(prefix)
	lastEpoch, hasEpoch := a.lastMigrationEpoch[prefix]
	previousShard, hasPreviousShard := a.lastMigrationFrom[prefix]
	return hasEpoch && hasPreviousShard &&
		target == previousShard &&
		a.epochIndex-lastEpoch <= a.reversalCooldown
}

func (a *AEROStateCollector) windowTPS(totalTx float64) float64 {
	if totalTx <= 0 || a.windowStart.IsZero() || a.windowEnd.IsZero() {
		return 0
	}
	duration := a.windowEnd.Sub(a.windowStart).Seconds()
	if duration <= 0 {
		return 0
	}
	return totalTx / duration
}

func (a *AEROStateCollector) writeMetricsRow(u_t, normVar, rawVar, tps_t, totalTx float64, metricPhase string) {
	a.writeMetricsRowWithMigration(u_t, normVar, rawVar, tps_t, totalTx, clamp01(a.lastMigrationCost), a.lastMigrationCount, metricPhase)
}

func (a *AEROStateCollector) writeMetricsRowWithMigration(u_t, normVar, rawVar, tps_t, totalTx, migrationCost float64, migrationCount int, metricPhase string) {
	metricsPath := filepath.Join(a.runDir, "metrics.csv")
	metricPhase = strings.ToLower(strings.TrimSpace(metricPhase))
	if metricPhase == "" {
		metricPhase = "workload"
	}
	appendLine(metricsPath, fmt.Sprintf("%d,%.6f,%.6f,%.6f,%.6f,%.0f,%.6f,%d,%s",
		a.epochIndex, u_t, normVar, rawVar, tps_t, totalTx, clamp01(migrationCost), migrationCount, metricPhase))
}

func (a *AEROStateCollector) sendState() {
	numShards := params.ShardNum
	perShard := make(map[string]any)
	shardLoads := make(map[uint64]float64, numShards)
	crossLoads := make([]float64, 0, numShards)
	totalCSTX := 0.0
	totalISTX := 0.0

	for sid := uint64(0); sid < uint64(numShards); sid++ {
		c := a.cstx[sid]
		i := a.istx[sid]
		load := c + i
		shardLoads[sid] = load
		crossLoads = append(crossLoads, c)
		totalCSTX += c
		totalISTX += i
		perShard[fmt.Sprintf("%d", sid)] = map[string]any{
			"cstx":        c,
			"istx":        i,
			"load":        load,
			"source_load": a.sourceLoads[sid],
		}
	}

	totalTx := totalCSTX + totalISTX
	u_t := totalCSTX / math.Max(totalTx, 1)
	rawVar := a.computeVariance(crossLoads)
	normVar := normalizedVariance(crossLoads)
	tps_t := a.windowTPS(totalTx)
	prefixes := a.sortedPrefixCandidates(totalTx, shardLoads)
	runtimePhase := strings.ToLower(strings.TrimSpace(a.aeroPhase))
	metricPhase := classifyAEROMetricPhase(totalCSTX, totalISTX, totalTx)

	shardStatsPath := filepath.Join(a.runDir, "epoch_shard_stats.csv")
	for sid := uint64(0); sid < uint64(numShards); sid++ {
		c := a.cstx[sid]
		i := a.istx[sid]
		appendLine(shardStatsPath, fmt.Sprintf("%d,%d,%d,%.6f,%.6f,%.6f",
			a.epochIndex, sid, a.blockCounts[sid], c, i, c+i))
	}

	txMatrixPath := filepath.Join(a.runDir, "tx_matrix_epoch.csv")
	keys := make([]matrixKey, 0, len(a.txMatrix))
	for key := range a.txMatrix {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].src == keys[j].src {
			return keys[i].dst < keys[j].dst
		}
		return keys[i].src < keys[j].src
	})
	for _, key := range keys {
		appendLine(txMatrixPath, fmt.Sprintf("%d,%d,%d,%.0f", a.epochIndex, key.src, key.dst, a.txMatrix[key]))
	}

	if totalTx == 0 {
		a.writeMetricsRowWithMigration(u_t, normVar, rawVar, tps_t, totalTx, 0, 0, metricPhase)
		a.notifyEmptyEpoch(a.epochIndex)
		log.Printf("[AERO] Epoch %d: empty epoch observed; signaling safe migration boundary", a.epochIndex)
		return
	}

	if metricPhase != "workload" {
		a.writeMetricsRowWithMigration(u_t, normVar, rawVar, tps_t, totalTx, 0, 0, metricPhase)
		log.Printf("[AERO] Epoch %d: metric_phase=%s runtime_phase=%s tx=%.0f; logging metric but skipping agent action", a.epochIndex, metricPhase, runtimePhase, totalTx)
		return
	}

	minControlTx := aeroMinControlTotalTx()
	if totalTx < minControlTx {
		a.writeMetricsRowWithMigration(u_t, normVar, rawVar, tps_t, totalTx, 0, 0, "small_tail")
		log.Printf("[AERO] Epoch %d: drain-tail tx=%.0f below control threshold %.0f; skipping agent action", a.epochIndex, totalTx, minControlTx)
		return
	}

	previousMigrationCost := clamp01(a.lastMigrationCost)
	state := map[string]any{
		"type":              "state",
		"epoch":             a.epochIndex,
		"num_shards":        numShards,
		"u_t":               u_t,
		"v_t":               rawVar,
		"norm_var_t":        normVar,
		"tps_t":             tps_t,
		"total_tx":          totalTx,
		"migration_cost_t":  previousMigrationCost,
		"migration_count_t": a.lastMigrationCount,
		"migrated_tx_t":     a.lastMigratedTx,
		"phase":             metricPhase,
		"runtime_phase":     runtimePhase,
		"per_shard":         perShard,
		"prefixes":          prefixes,
	}

	a.metricHistory = append(a.metricHistory, MetricSnapshot{Epoch: a.epochIndex, U_t: u_t, NormVar: normVar})
	log.Printf("[AERO] Epoch %d: tps=%.2f tx=%.0f u=%.4f norm_var=%.4f candidates=%d", a.epochIndex, tps_t, totalTx, u_t, normVar, len(prefixes))
	if a.client == nil {
		log.Println("[AERO] client not initialized, skipping agent communication")
		a.lastMigrationCost = 0
		a.lastMigrationCount = 0
		a.lastMigratedTx = 0
		a.writeMetricsRow(u_t, normVar, rawVar, tps_t, totalTx, metricPhase)
		return
	}

	action, err := a.client.RequestAction(state)
	if err != nil {
		log.Println("[AERO] failed to send state:", err)
		a.lastMigrationCost = 0
		a.lastMigrationCount = 0
		a.lastMigratedTx = 0
		a.writeMetricsRow(u_t, normVar, rawVar, tps_t, totalTx, metricPhase)
		return
	}

	// AERO_NOOP_ONLY=1: log metrics but do not apply any migrations
	if os.Getenv("AERO_NOOP_ONLY") == "1" {
		a.lastMigrationCost = 0
		a.lastMigrationCount = 0
		a.lastMigratedTx = 0
		a.writeMetricsRow(u_t, normVar, rawVar, tps_t, totalTx, metricPhase)
		return
	}

	a.applyAction(action, prefixes, totalTx)
	a.writeMetricsRow(u_t, normVar, rawVar, tps_t, totalTx, metricPhase)
}

func (a *AEROStateCollector) sanitizeMigrations(migs []params.AEROMigration, totalTx float64) []params.AEROMigration {
	availableSlots := len(migs)
	if a.maxPendingMigrations > 0 {
		availableSlots = a.maxPendingMigrations - len(a.pendingMigrations)
		if availableSlots <= 0 {
			return nil
		}
		if availableSlots > len(migs) {
			availableSlots = len(migs)
		}
	}

	pendingPrefixes := make(map[string]struct{}, len(a.pendingMigrations))
	projectedLoads := make(map[uint64]float64, params.ShardNum)
	projectedSourceLoads := make(map[uint64]float64, params.ShardNum)
	for sid := uint64(0); sid < uint64(params.ShardNum); sid++ {
		projectedLoads[sid] = a.cstx[sid] + a.istx[sid]
		projectedSourceLoads[sid] = a.sourceLoads[sid]
	}
	for _, mig := range a.pendingMigrations {
		prefix := normalizePrefix(mig.Prefix)
		if prefix != "" {
			pendingPrefixes[prefix] = struct{}{}
			if ps := a.prefixStats[prefix]; ps != nil {
				movedLoad := 0.5 * ps.Total
				projectedLoads[uint64(mig.From)] = math.Max(0, projectedLoads[uint64(mig.From)]-movedLoad)
				projectedLoads[uint64(mig.To)] += movedLoad
				applyProjectedSourceMove(projectedSourceLoads, ps, uint64(mig.From), uint64(mig.To))
			}
		}
	}

	seenPrefixes := make(map[string]struct{}, len(migs))
	minBenefit := 1.0
	maxTargetLoad := totalTx / math.Max(float64(params.ShardNum), 1) * 1.15
	if totalTx > 0 {
		minBenefit = math.Max(1.0, totalTx*params.AEROMinMigrationGainFraction)
	}

	clean := make([]params.AEROMigration, 0, len(migs))
	for _, mig := range migs {
		if len(clean) >= availableSlots {
			break
		}
		prefix := normalizePrefix(mig.Prefix)
		if prefix == "" || mig.From == mig.To {
			continue
		}
		if mig.From < 0 || mig.To < 0 || mig.From >= params.ShardNum || mig.To >= params.ShardNum {
			continue
		}
		if _, exists := seenPrefixes[prefix]; exists {
			continue
		}
		if _, exists := pendingPrefixes[prefix]; exists {
			continue
		}
		if a.migrationOnCooldown(prefix) {
			continue
		}
		if a.migrationWouldReverse(prefix, uint64(mig.To)) {
			continue
		}

		ps := a.prefixStats[prefix]
		if ps == nil {
			continue
		}
		currentShard := int(ps.Shard)
		if mig.From != currentShard || currentShard == mig.To {
			continue
		}

		targetCount := ps.TargetCounts[uint64(mig.To)]
		currentCount := ps.TargetCounts[uint64(currentShard)]
		if targetCount-currentCount < minBenefit {
			continue
		}
		movedLoad := 0.5 * ps.Total
		if projectedLoads[uint64(mig.To)]+movedLoad > math.Max(maxTargetLoad, 1) {
			continue
		}
		if !migrationPreservesSourceCapacity(projectedSourceLoads, ps, uint64(mig.To)) {
			continue
		}

		mig.Prefix = prefix
		mig.From = currentShard
		clean = append(clean, mig)
		seenPrefixes[prefix] = struct{}{}
		projectedLoads[uint64(currentShard)] = math.Max(0, projectedLoads[uint64(currentShard)]-movedLoad)
		projectedLoads[uint64(mig.To)] += movedLoad
		applyProjectedSourceMove(projectedSourceLoads, ps, uint64(currentShard), uint64(mig.To))
	}
	return clean
}

func (a *AEROStateCollector) applyAction(action map[string]any, prefixes []map[string]any, totalTx float64) {
	migs := make([]params.AEROMigration, 0)
	if rawMigs, ok := action["migrations"].([]interface{}); ok {
		for _, m := range rawMigs {
			mb, _ := json.Marshal(m)
			var mm params.AEROMigration
			if err := json.Unmarshal(mb, &mm); err == nil && normalizePrefix(mm.Prefix) != "" {
				mm.Prefix = normalizePrefix(mm.Prefix)
				migs = append(migs, mm)
			}
		}
	} else if rawAction, ok := action["action"].(map[string]interface{}); ok {
		mig := a.migrationFromAction(rawAction, prefixes)
		if mig != nil {
			migs = append(migs, *mig)
		}
	}

	requested := len(migs)
	migs = a.sanitizeMigrations(migs, totalTx)
	if requested > 0 && len(migs) < requested {
		log.Printf("[AERO] Accepted %d/%d requested migrations after validation", len(migs), requested)
	}

	a.lastMigrationCost = 0
	a.lastMigrationCount = 0
	a.lastMigratedTx = 0
	if len(migs) == 0 {
		return
	}

	for i := range migs {
		migs[i].Prefix = normalizePrefix(migs[i].Prefix)
		if ps := a.prefixStats[migs[i].Prefix]; ps != nil && totalTx > 0 {
			a.lastMigrationCost += ps.Total / totalTx
			a.lastMigratedTx += ps.Total
		}
	}
	a.lastMigrationCost = clamp01(a.lastMigrationCost)
	a.lastMigrationCount = len(migs)

	a.pendingMigrations = append(a.pendingMigrations, migs...)
	if a.lastMigrationEpoch == nil {
		a.lastMigrationEpoch = make(map[string]int)
	}
	if a.lastMigrationFrom == nil {
		a.lastMigrationFrom = make(map[string]uint64)
	}
	for _, mig := range migs {
		a.lastMigrationEpoch[mig.Prefix] = a.epochIndex
		a.lastMigrationFrom[mig.Prefix] = uint64(mig.From)
	}
	log.Printf("[AERO] Queued %d pending migrations for next safe boundary", len(migs))

	migrationsPath := filepath.Join(a.runDir, "migrations.csv")
	for _, mig := range migs {
		prefixTotal := 0.0
		if ps := a.prefixStats[mig.Prefix]; ps != nil {
			prefixTotal = ps.Total
		}
		cost := 0.0
		if totalTx > 0 {
			cost = clamp01(prefixTotal / totalTx)
		}
		appendLine(migrationsPath, fmt.Sprintf("%d,%d,%s,%d,%d,%.0f,%.6f,pending",
			a.epochIndex, time.Now().Unix(), mig.Prefix, mig.From, mig.To, prefixTotal, cost))
	}
}

func (a *AEROStateCollector) migrationFromAction(action map[string]interface{}, prefixes []map[string]any) *params.AEROMigration {
	if kind, ok := action["kind"].(string); ok && strings.ToLower(kind) == "noop" {
		return nil
	}
	idxFloat, ok := action["prefix_index"].(float64)
	if !ok {
		return nil
	}
	targetFloat, ok := action["target_shard"].(float64)
	if !ok {
		return nil
	}
	idx := int(idxFloat)
	target := int(targetFloat)
	if idx < 0 || idx >= len(prefixes) || target < 0 || target >= params.ShardNum {
		return nil
	}
	prefix, _ := prefixes[idx]["prefix"].(string)
	fromFloat, _ := prefixes[idx]["current_shard"].(uint64)
	from := int(fromFloat)
	if rawFrom, ok := prefixes[idx]["current_shard"].(float64); ok {
		from = int(rawFrom)
	}
	if prefix == "" || from == target {
		return nil
	}
	return &params.AEROMigration{Prefix: normalizePrefix(prefix), From: from, To: target}
}

func (a *AEROStateCollector) rotateWindow() {
	a.prevPrefixStats = make(map[string]map[string]float64, len(a.prefixStats))
	for prefix, ps := range a.prefixStats {
		a.prevPrefixStats[prefix] = map[string]float64{
			"cstx": ps.CSTX,
			"istx": ps.ISTX,
		}
	}
	a.cstx = make(map[uint64]float64)
	a.istx = make(map[uint64]float64)
	a.sourceLoads = make(map[uint64]float64)
	a.blockCounts = make(map[uint64]int)
	a.prefixStats = make(map[string]*prefixWindowStats)
	a.txMatrix = make(map[matrixKey]float64)
	a.blockCounter = 0
	a.windowStart = time.Time{}
	a.windowEnd = time.Time{}
}
