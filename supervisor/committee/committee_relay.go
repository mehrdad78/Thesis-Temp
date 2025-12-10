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
	"io"
	"log"
	"math/big"
	"os"
	"time"
	"net"
	"fmt"  
)
// AeroClientLike is a lightweight interface to avoid circular import
type AeroClientLike interface {
    EnsureConn() error
    Close()
    // Expose conn for writing (since AeroClient.conn is public)
    GetConn() net.Conn
}

type RelayCommitteeModule struct {
    IpNodeTable   map[uint64]map[uint64]string
    Ss            *signal.StopSignal
    sl            *supervisor_log.SupervisorLog
    csvPath       string
    dataTotalNum  int
    nowDataNum    int
    batchDataNum  int
    AeroClient    AeroClientLike // ✅ use interface, not *supervisor.AeroClient
}

// ApplyMigrations receives migration actions from the AERO agent
// and updates the shard assignment map accordingly.
func (c *RelayCommitteeModule) ApplyMigrations(migs []params.AEROMigration) {

    log.Println("[AERO] Applying migrations from agent...")
    for _, mig := range migs {
        log.Printf("[AERO] Moving prefix %s from shard %d → shard %d", mig.Prefix, mig.From, mig.To)

        // Ensure global prefix map exists
        if params.PrefixShardMap == nil {
            params.PrefixShardMap = make(map[string]uint64)
        }

        params.PrefixShardMap[mig.Prefix] = uint64(mig.To)
        log.Printf("[AERO] Updated mapping: %s → shard %d", mig.Prefix, mig.To)
    }

    // Optionally save mapping for debugging / visualization
    savePath := "results/AERO/migrations.csv"
    f, _ := os.OpenFile(savePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
    defer f.Close()
    for _, mig := range migs {
        fmt.Fprintf(f, "%d,%s,%d,%d\n", time.Now().Unix(), mig.Prefix, mig.From, mig.To)
    }

    log.Printf("[AERO] Current PrefixShardMap: %+v", params.PrefixShardMap)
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

func (rthm *RelayCommitteeModule) txSending(txlist []*core.Transaction) {
	// the txs will be sent
	sendToShard := make(map[uint64][]*core.Transaction)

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
		var sendersid uint64

		// --- Default shard assignment ---
		sendersid = uint64(utils.Addr2Shard(tx.Sender))

		// --- Extract Ethereum-style prefix (skip "0x") ---
		senderStr := string(tx.Sender)
		if len(senderStr) > 2 && senderStr[:2] == "0x" {
			senderStr = senderStr[2:]
		}
		// use first 4 hex characters as prefix (e.g., "ab12")
		senderPrefix := ""
		if len(senderStr) >= 4 {
			senderPrefix = senderStr[:4]
		}

		// --- AERO-aware sender redirection ---
		if newShard, ok := params.PrefixShardMap[senderPrefix]; ok {
			log.Printf("[AERO] Redirected tx from prefix 0x%s to shard %d", senderPrefix, newShard)
			sendersid = newShard
		}

		// Optional: recipient-based migration (if needed)
		recipientStr := string(tx.Recipient)
		if len(recipientStr) > 2 && recipientStr[:2] == "0x" {
			recipientStr = recipientStr[2:]
		}
		recipientPrefix := ""
		if len(recipientStr) >= 4 {
			recipientPrefix = recipientStr[:4]
		}
		if newShard, ok := params.PrefixShardMap[recipientPrefix]; ok {
			log.Printf("[AERO] Redirected tx for recipient prefix 0x%s to shard %d", recipientPrefix, newShard)
			sendersid = newShard
		}

		sendToShard[sendersid] = append(sendToShard[sendersid], tx)
	}
}


// read transactions, the Number of the transactions is - batchDataNum
// read transactions, the Number of the transactions is - batchDataNum
// read transactions, the Number of the transactions is - batchDataNum
func (rthm *RelayCommitteeModule) MsgSendingControl() {
	log.Printf("[AERO] Starting transaction processing from %s", rthm.csvPath)
	
	txfile, err := os.Open(rthm.csvPath)
	if err != nil {
		log.Panic(err)
	}
	defer txfile.Close()

	reader := csv.NewReader(txfile)
	txlist := make([]*core.Transaction, 0) // save the txs in this epoch (round)

	for {
		data, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Panic(err)
		}

		if tx, ok := data2tx(data, uint64(rthm.nowDataNum)); ok {
			txlist = append(txlist, tx)
			rthm.nowDataNum++
		}

		// Re-shard condition, enough edges
		if len(txlist) == int(rthm.batchDataNum) || rthm.nowDataNum == rthm.dataTotalNum {
			rthm.txSending(txlist)
			txlist = make([]*core.Transaction, 0)
			rthm.Ss.StopGap_Reset()
		}

		// ✅ Termination condition
		if rthm.nowDataNum >= rthm.dataTotalNum {
			log.Printf("[AERO] Completed processing %d transactions", rthm.nowDataNum)
			
			// Signal completion to agent
			if rthm.AeroClient != nil {
				if err := rthm.AeroClient.EnsureConn(); err == nil {
					doneMsg := []byte(`{"type":"done"}` + "\n")
					if _, err := rthm.AeroClient.GetConn().Write(doneMsg); err != nil {
						log.Printf("[AERO] Error sending done message: %v", err)
					} else {
						log.Println("[AERO] Successfully sent 'done' message to agent")
					}
				}
			}
			break
		}
	}
}



// no operation here
func (rthm *RelayCommitteeModule) HandleBlockInfo(b *message.BlockInfoMsg) {
	rthm.sl.Slog.Printf("received from shard %d in epoch %d.\n", b.SenderShardID, b.Epoch)
}
