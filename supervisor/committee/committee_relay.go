package committee

import (
	"blockEmulator/core"
	"blockEmulator/message"
	"blockEmulator/networks"
	"blockEmulator/params"
	"blockEmulator/supervisor/signal"
	"blockEmulator/supervisor/supervisor_log"
	"blockEmulator/utils"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// AeroClientLike is a lightweight interface to avoid circular import
type AeroClientLike interface {
	EnsureConn() error
	Close()
	// Expose conn for writing (since AeroClient.conn is public)
	GetConn() net.Conn
}

type AeroCoordinatorLike interface {
	ResetEmptyEpochSignal()
	WaitForEmptyEpoch(timeout time.Duration) (int, bool)
	TakePendingMigrations() []params.AEROMigration
	RestorePendingMigrations([]params.AEROMigration)
	RunDir() string
	SetAEROPhase(string)
}

type RelayCommitteeModule struct {
	IpNodeTable  map[uint64]map[uint64]string
	Ss           *signal.StopSignal
	sl           *supervisor_log.SupervisorLog
	csvPath      string
	dataTotalNum int
	nowDataNum   int
	batchDataNum int
	AeroClient   AeroClientLike // ✅ use interface, not *supervisor.AeroClient

	AeroCoordinator AeroCoordinatorLike

	// Chunked selection parameters
	numChunks  int // Number of chunks to divide dataset into (default 10)
	txPerChunk int // Transactions to select from each chunk (default 10)
}

func normalizeAEROPrefix(prefix string) string {
	return params.NormalizeAEROPrefix(prefix)
}

func aeroAccountPrefix(addr utils.Address) string {
	return params.AEROPrefixFromAddress(string(addr))
}

// ApplyMigrations receives migration actions from the AERO agent
// and updates the shard assignment map accordingly.
func (c *RelayCommitteeModule) ApplyMigrations(migs []params.AEROMigration) {

	log.Println("[AERO] Applying migrations from agent...")
	clean := make([]params.AEROMigration, 0, len(migs))
	seenPrefixes := make(map[string]struct{}, len(migs))
	for _, mig := range migs {
		prefix := normalizeAEROPrefix(mig.Prefix)
		if prefix == "" || mig.From == mig.To {
			continue
		}
		if mig.From < 0 || mig.To < 0 || mig.From >= params.ShardNum || mig.To >= params.ShardNum {
			continue
		}
		if _, exists := seenPrefixes[prefix]; exists {
			log.Printf("[AERO] Skipping duplicate migration for prefix %s in one boundary batch", prefix)
			continue
		}
		seenPrefixes[prefix] = struct{}{}
		mig.Prefix = prefix
		clean = append(clean, mig)
		log.Printf("[AERO] Moving prefix %s from shard %d → shard %d", mig.Prefix, mig.From, mig.To)

		params.SetAEROPrefixShard(prefix, uint64(mig.To))
		log.Printf("[AERO] Updated mapping: %s → shard %d", mig.Prefix, mig.To)
	}
	if len(clean) > 0 {
		c.broadcastAEROMigrations(clean)
	}

	// Optionally save mapping for debugging / visualization
	savePath := filepath.Join("results", "AERO", "migrations.csv")
	if params.AERORunDir != "" {
		savePath = filepath.Join(params.AERORunDir, "migration_map.csv")
	}
	f, err := os.OpenFile(savePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Printf("[AERO] failed to open migration map CSV %s: %v", savePath, err)
		return
	}
	defer f.Close()
	for _, mig := range clean {
		fmt.Fprintf(f, "%d,%s,%d,%d\n", time.Now().Unix(), normalizeAEROPrefix(mig.Prefix), mig.From, mig.To)
	}
	if params.AERORunDir != "" {
		migrationsPath := filepath.Join(params.AERORunDir, "migrations.csv")
		for _, mig := range clean {
			appendLine := fmt.Sprintf("-1,%d,%s,%d,%d,0,0.000000,applied",
				time.Now().Unix(), normalizeAEROPrefix(mig.Prefix), mig.From, mig.To)
			appendDiagnosticCSV(migrationsPath,
				"epoch,timestamp,prefix,from,to,prefix_total,cost,status",
				appendLine)
		}
	}

	log.Printf("[AERO] Current PrefixShardMap: %+v", params.SnapshotAEROPrefixShardMap())
}

func (c *RelayCommitteeModule) broadcastAEROMigrations(migs []params.AEROMigration) {
	update := message.AEROMigrationUpdate{Migrations: migs}
	payload, err := json.Marshal(update)
	if err != nil {
		log.Printf("[AERO] failed to marshal migration update: %v", err)
		return
	}
	msg := message.MergeMessage(message.CAEROMigration, payload)
	receivers := 0
	for sid := uint64(0); sid < uint64(params.ShardNum); sid++ {
		for nid := uint64(0); nid < uint64(params.NodesInShard); nid++ {
			addr, ok := c.IpNodeTable[sid][nid]
			if !ok || addr == "" {
				continue
			}
			receivers++
			networks.TcpDial(msg, addr)
		}
	}
	log.Printf("[AERO] Broadcasted %d migration updates to %d PBFT nodes", len(migs), receivers)
	time.Sleep(500 * time.Millisecond)
}

func NewRelayCommitteeModule(Ip_nodeTable map[uint64]map[uint64]string, Ss *signal.StopSignal, slog *supervisor_log.SupervisorLog, csvFilePath string, dataNum, batchNum int) *RelayCommitteeModule {
	return &RelayCommitteeModule{
		csvPath:      csvFilePath,
		dataTotalNum: dataNum,
		batchDataNum: batchNum,
		nowDataNum:   0,
		IpNodeTable:  Ip_nodeTable,
		Ss:           Ss,
		sl:           slog,
		numChunks:    10,   // Default: 10 chunks
		txPerChunk:   1000, // Select 1000 transactions from each chunk
	}
}

// transfrom, data to transaction
// check whether it is a legal txs meesage. if so, read txs and put it into the txlist
func data2tx(data []string, nonce uint64) (*core.Transaction, bool) {
	if data[6] == "0" && data[7] == "0" && len(data[3]) > 16 && len(data[4]) > 16 && data[3] != data[4] {
		val, ok := new(big.Int).SetString(data[8], 10)
		if !ok {
			log.Panic("new int failed\n")
		}
		tx := core.NewTransaction(data[3][2:], data[4][2:], val, nonce, time.Now())
		return tx, true
	}
	return &core.Transaction{}, false
}

func (rthm *RelayCommitteeModule) HandleOtherMessage([]byte) {}

func routedSenderShard(tx *core.Transaction) (uint64, bool, bool) {
	shard := uint64(utils.Addr2Shard(tx.Sender))
	senderRedirected := false
	recipientRedirected := false

	senderPrefix := aeroAccountPrefix(tx.Sender)
	if newShard, ok := params.GetAEROPrefixShard(senderPrefix); ok {
		shard = newShard
		senderRedirected = true
	}

	return shard, senderRedirected, recipientRedirected
}

func formatShardCounts(counts map[uint64]int) string {
	parts := make([]string, 0, params.ShardNum)
	for sid := uint64(0); sid < uint64(params.ShardNum); sid++ {
		parts = append(parts, fmt.Sprintf("%d=%d", sid, counts[sid]))
	}
	return strings.Join(parts, " ")
}

func appendDiagnosticCSV(path, header, line string) {
	if path == "" {
		return
	}
	if _, err := os.Stat(path); os.IsNotExist(err) {
		f, openErr := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if openErr == nil {
			_, _ = f.WriteString(header + "\n")
			_ = f.Close()
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Printf("[AERO] failed to open diagnostic CSV %s: %v", path, err)
		return
	}
	defer f.Close()
	_, _ = f.WriteString(line + "\n")
}

func appendAEROBatchProgress(path string, batchIndex, startTx, endTx, batchSize, applied int, waitSeconds float64) {
	appendDiagnosticCSV(path,
		"batch_index,start_tx,end_tx,batch_size,pending_migrations_applied,wait_seconds",
		fmt.Sprintf("%d,%d,%d,%d,%d,%.3f", batchIndex, startTx, endTx, batchSize, applied, waitSeconds))
}

func (rthm *RelayCommitteeModule) logInjectionAssignment(txlist []*core.Transaction, epochIndex int) {
	counts := make(map[uint64]int)
	senderRedirects := 0
	recipientRedirects := 0
	outOfRange := make(map[uint64]int)

	for _, tx := range txlist {
		shard, senderRedirected, recipientRedirected := routedSenderShard(tx)
		if shard >= uint64(params.ShardNum) {
			outOfRange[shard]++
			continue
		}
		counts[shard]++
		if senderRedirected {
			senderRedirects++
		}
		if recipientRedirected {
			recipientRedirects++
		}
	}

	log.Printf("[AERO] injection assignment epoch=%d total=%d shards=%s sender_redirects=%d recipient_redirects=%d out_of_range=%v",
		epochIndex, len(txlist), formatShardCounts(counts), senderRedirects, recipientRedirects, outOfRange)

	if params.AERORunDir == "" {
		return
	}
	path := filepath.Join(params.AERORunDir, "injection_assignment.csv")
	keys := make([]int, 0, params.ShardNum)
	for sid := 0; sid < params.ShardNum; sid++ {
		keys = append(keys, sid)
	}
	sort.Ints(keys)
	for _, sid := range keys {
		appendDiagnosticCSV(path,
			"epoch,shard,assigned_tx,total_tx,sender_redirects,recipient_redirects,out_of_range",
			fmt.Sprintf("%d,%d,%d,%d,%d,%d,%d",
				epochIndex, sid, counts[uint64(sid)], len(txlist), senderRedirects, recipientRedirects, len(outOfRange)))
	}
}

func (rthm *RelayCommitteeModule) txSending(txlist []*core.Transaction) {
	// the txs will be sent
	sendToShard := make(map[uint64][]*core.Transaction)
	rthm.logInjectionAssignment(txlist, -1)

	for idx := 0; idx <= len(txlist); idx++ {
		if idx > 0 && (idx%params.InjectSpeed == 0 || idx == len(txlist)) {
			// send to shard
			for sid := uint64(0); sid < uint64(params.ShardNum); sid++ {
				it := message.InjectTxs{
					Txs:       sendToShard[sid],
					ToShardID: sid,
				}
				itByte, err := json.Marshal(it)
				if err != nil {
					log.Panic(err)
				}
				sendMsg := message.MergeMessage(message.CInject, itByte)
				go networks.TcpDial(sendMsg, rthm.IpNodeTable[sid][0])
			}
			sendToShard = make(map[uint64][]*core.Transaction)
			time.Sleep(time.Second)
		}
		if idx == len(txlist) {
			break
		}

		tx := txlist[idx]
		sendersid, _, _ := routedSenderShard(tx)

		sendToShard[sendersid] = append(sendToShard[sendersid], tx)
	}
}

// read transactions and inject them once (default behavior)
func (rthm *RelayCommitteeModule) MsgSendingControl() {
	log.Printf("Starting transaction processing from %s", rthm.csvPath)

	// Load transactions from CSV
	txlist, err := rthm.loadTransactionsFromCSV()
	if err != nil {
		log.Printf("Error loading transactions: %v", err)
		return
	}
	log.Printf("Loaded %d transactions", len(txlist))

	if params.AEROModeEnabled == 1 && rthm.AeroCoordinator != nil {
		rthm.txSendingAEROBatches(txlist)
		log.Printf("Completed AERO batched transaction injection")
		return
	}

	// Inject transactions once (default behavior)
	rthm.txSending(txlist)

	log.Printf("Completed transaction injection")
}

func (rthm *RelayCommitteeModule) txSendingAEROBatches(txlist []*core.Transaction) {
	batchSize := params.TxBatchSize
	if batchSize <= 0 {
		batchSize = rthm.batchDataNum
	}
	if batchSize <= 0 {
		batchSize = len(txlist)
	}

	progressPath := ""
	if rthm.AeroCoordinator.RunDir() != "" {
		progressPath = filepath.Join(rthm.AeroCoordinator.RunDir(), "aero_batch_progress.csv")
	}

	batchIndex := 0
	for start := 0; start < len(txlist); start += batchSize {
		end := start + batchSize
		if end > len(txlist) {
			end = len(txlist)
		}

		rthm.AeroCoordinator.ResetEmptyEpochSignal()
		log.Printf("[AERO] Injecting batch %d tx_range=[%d,%d) size=%d", batchIndex, start, end, end-start)
		rthm.AeroCoordinator.SetAEROPhase("inject")
		rthm.injectTransactionsForEpoch(txlist[start:end], batchIndex)
		rthm.AeroCoordinator.SetAEROPhase("drain")

		waitStart := time.Now()
		emptyEpoch, drained := rthm.waitForAERODrain(batchIndex, false)
		waitSeconds := time.Since(waitStart).Seconds()
		applied := rthm.applyPendingMigrationsAtBoundary(batchIndex, emptyEpoch, drained)
		appendAEROBatchProgress(progressPath, batchIndex, start, end, end-start, applied, waitSeconds)

		batchIndex++
	}

	rthm.AeroCoordinator.SetAEROPhase("drain")
	waitStart := time.Now()
	emptyEpoch, drained := rthm.waitForAERODrain(batchIndex, true)
	waitSeconds := time.Since(waitStart).Seconds()
	applied := rthm.applyPendingMigrationsAtBoundary(batchIndex, emptyEpoch, drained)
	appendAEROBatchProgress(progressPath, batchIndex, len(txlist), len(txlist), 0, applied, waitSeconds)
	rthm.AeroCoordinator.SetAEROPhase("idle")
}

func (rthm *RelayCommitteeModule) waitForAERODrain(batchIndex int, requireFullEpoch bool) (int, bool) {
	timeout := time.Duration(params.Block_Interval*params.ShardNum*4) * time.Millisecond
	if timeout < 30*time.Second {
		timeout = 30 * time.Second
	}
	if requireFullEpoch || params.AEROFastDrainEnabled != 1 {
		for {
			emptyEpoch, ok := rthm.AeroCoordinator.WaitForEmptyEpoch(timeout)
			if ok {
				log.Printf("[AERO] Batch %d drained at full empty AERO epoch %d", batchIndex, emptyEpoch)
				return emptyEpoch, true
			}
			pending := rthm.AeroCoordinator.TakePendingMigrations()
			if len(pending) == 0 {
				log.Printf("[AERO] Batch %d full-epoch drain timed out with no pending migrations; continuing", batchIndex)
				return 0, false
			}
			rthm.AeroCoordinator.RestorePendingMigrations(pending)
			log.Printf("[AERO] Batch %d full-epoch drain timed out with %d pending migrations; waiting for a safe boundary", batchIndex, len(pending))
		}
	}

	const pollInterval = 250 * time.Millisecond
	deadline := time.Now().Add(timeout)

	for {
		if rthm.Ss != nil && rthm.Ss.GapEnough() {
			log.Printf("[AERO] Batch %d drained after the consecutive-empty-block threshold", batchIndex)
			return 0, true
		}

		waitFor := pollInterval
		if remaining := time.Until(deadline); remaining < waitFor {
			waitFor = remaining
		}
		if waitFor <= 0 {
			pending := rthm.AeroCoordinator.TakePendingMigrations()
			if len(pending) == 0 {
				log.Printf("[AERO] Batch %d drain wait timed out with no pending migrations; continuing", batchIndex)
				return 0, false
			}
			rthm.AeroCoordinator.RestorePendingMigrations(pending)
			log.Printf("[AERO] Batch %d drain wait timed out with %d pending migrations; waiting for a safe boundary", batchIndex, len(pending))
			deadline = time.Now().Add(timeout)
			continue
		}

		emptyEpoch, ok := rthm.AeroCoordinator.WaitForEmptyEpoch(waitFor)
		if ok {
			log.Printf("[AERO] Batch %d drained at empty AERO epoch %d", batchIndex, emptyEpoch)
			return emptyEpoch, true
		}
	}
}

func (rthm *RelayCommitteeModule) applyPendingMigrationsAtBoundary(batchIndex, emptyEpoch int, drained bool) int {
	pending := rthm.AeroCoordinator.TakePendingMigrations()
	if len(pending) == 0 {
		return 0
	}
	if !drained {
		rthm.AeroCoordinator.RestorePendingMigrations(pending)
		log.Printf("[AERO] Batch %d has %d pending migrations but no drain boundary; keeping pending", batchIndex, len(pending))
		return 0
	}
	log.Printf("[AERO] Applying %d pending migrations after empty AERO epoch %d", len(pending), emptyEpoch)
	rthm.ApplyMigrations(pending)
	return len(pending)
}

// loadTransactionsFromCSV reads all transactions from the CSV file
func (rthm *RelayCommitteeModule) loadTransactionsFromCSV() ([]*core.Transaction, error) {
	txfile, err := os.Open(rthm.csvPath)
	if err != nil {
		return nil, err
	}
	defer txfile.Close()

	reader := csv.NewReader(txfile)
	allTxs := make([]*core.Transaction, 0)
	txCount := 0

	for {
		data, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}

		if tx, ok := data2tx(data, uint64(txCount)); ok {
			allTxs = append(allTxs, tx)
			txCount++
		}

		// Limit to configured total data size
		if txCount >= rthm.dataTotalNum {
			break
		}
	}

	return allTxs, nil
}

// loadTransactionsFromChunks divides the dataset into chunks and selects representative transactions
func (rthm *RelayCommitteeModule) loadTransactionsFromChunks() ([]*core.Transaction, error) {
	log.Printf("[AERO] Loading transactions with chunked selection: %d chunks, %d tx/chunk", rthm.numChunks, rthm.txPerChunk)

	// Load all transactions first
	txfile, err := os.Open(rthm.csvPath)
	if err != nil {
		return nil, err
	}
	defer txfile.Close()

	reader := csv.NewReader(txfile)
	allTxs := make([]*core.Transaction, 0)
	txCount := 0

	for {
		data, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}

		if tx, ok := data2tx(data, uint64(txCount)); ok {
			allTxs = append(allTxs, tx)
			txCount++
		}

		// Limit to configured total data size
		if txCount >= rthm.dataTotalNum {
			break
		}
	}

	log.Printf("[AERO] Loaded %d total transactions", len(allTxs))

	// Divide into chunks and select transactions from each chunk
	selectedTxs := make([]*core.Transaction, 0)
	chunkSize := len(allTxs) / rthm.numChunks

	if chunkSize == 0 {
		log.Printf("[AERO] Warning: chunk size is 0, returning all transactions")
		return allTxs, nil
	}

	for chunkIdx := 0; chunkIdx < rthm.numChunks; chunkIdx++ {
		start := chunkIdx * chunkSize
		end := start + chunkSize

		if chunkIdx == rthm.numChunks-1 {
			// Last chunk gets remaining transactions
			end = len(allTxs)
		}

		chunk := allTxs[start:end]

		// Select txPerChunk transactions evenly distributed in this chunk
		selectCount := rthm.txPerChunk
		if selectCount > len(chunk) {
			selectCount = len(chunk)
		}

		step := 1
		if selectCount > 0 && len(chunk) > selectCount {
			step = len(chunk) / selectCount
		}

		selectedInChunk := 0
		for i := 0; i < selectCount && i*step < len(chunk); i++ {
			selectedTxs = append(selectedTxs, chunk[i*step])
			selectedInChunk++
		}

		log.Printf("[AERO] Chunk %d (range %d-%d): selected %d/%d transactions", chunkIdx, start, end-1, selectedInChunk, len(chunk))
	}

	log.Printf("[AERO] ✅ Total selected transactions: %d from %d chunks", len(selectedTxs), rthm.numChunks)
	return selectedTxs, nil
}

// injectTransactionsForEpoch sends a batch of transactions to shards
func (rthm *RelayCommitteeModule) injectTransactionsForEpoch(txlist []*core.Transaction, epochIndex int) {
	sendToShard := make(map[uint64][]*core.Transaction)
	rthm.logInjectionAssignment(txlist, epochIndex)

	for idx := 0; idx <= len(txlist); idx++ {
		if idx > 0 && (idx%params.InjectSpeed == 0 || idx == len(txlist)) {
			// send to shard
			for sid := uint64(0); sid < uint64(params.ShardNum); sid++ {
				it := message.InjectTxs{
					Txs:       sendToShard[sid],
					ToShardID: sid,
				}
				itByte, err := json.Marshal(it)
				if err != nil {
					log.Panic(err)
				}
				sendMsg := message.MergeMessage(message.CInject, itByte)
				go networks.TcpDial(sendMsg, rthm.IpNodeTable[sid][0])
			}
			sendToShard = make(map[uint64][]*core.Transaction)
			time.Sleep(time.Second)
		}
		if idx == len(txlist) {
			break
		}

		tx := txlist[idx]
		sendersid, _, _ := routedSenderShard(tx)

		sendToShard[sendersid] = append(sendToShard[sendersid], tx)
	}

	rthm.Ss.StopGap_Reset()
}

// no operation here
func (rthm *RelayCommitteeModule) HandleBlockInfo(b *message.BlockInfoMsg) {
	rthm.sl.Slog.Printf("received from shard %d in epoch %d.\n", b.SenderShardID, b.Epoch)
}
