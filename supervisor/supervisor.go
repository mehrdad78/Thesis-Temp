// Supervisor is an abstract role in this simulator that may read txs, generate partition infos,
// and handle history data.

package supervisor

import (
	"blockEmulator/message"
	"blockEmulator/networks"
	"blockEmulator/params"
	"blockEmulator/supervisor/committee"
	"blockEmulator/supervisor/measure"
	"blockEmulator/supervisor/signal"
	"blockEmulator/supervisor/supervisor_log"
	"bufio"
	"encoding/json"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"time"
	"fmt"
    "path/filepath"
)

type Supervisor struct {
	// basic infos
	IPaddr       string // ip address of this Supervisor
	ChainConfig  *params.ChainConfig
	Ip_nodeTable map[uint64]map[uint64]string

	// tcp control
	listenStop bool
	tcpLn      net.Listener
	tcpLock    sync.Mutex
	// logger module
	sl *supervisor_log.SupervisorLog

	// control components
	Ss *signal.StopSignal // to control the stop message sending

	// supervisor and committee components
	comMod committee.CommitteeModule

	// measure components
	testMeasureMods []measure.MeasureModule

	// diy, add more structures or classes here ...
	AeroClient *AeroClient
	EpochCount int
	
	AeroStateCollector *AEROStateCollector
}

func (d *Supervisor) NewSupervisor(ip string, pcc *params.ChainConfig, committeeMethod string, measureModNames ...string) {
	d.IPaddr = ip
	d.ChainConfig = pcc
	d.Ip_nodeTable = params.IPmap_nodeTable

	d.sl = supervisor_log.NewSupervisorLog()

	d.Ss = signal.NewStopSignal(3 * int(pcc.ShardNums))

	d.AeroClient = NewAeroClient("127.0.0.1:5000")
	d.AeroStateCollector = NewAEROStateCollector(d, d.AeroClient)




	switch committeeMethod {
	case "CLPA_Broker":
		d.comMod = committee.NewCLPACommitteeMod_Broker(d.Ip_nodeTable, d.Ss, d.sl, params.DatasetFile, params.TotalDataSize, params.TxBatchSize, params.ReconfigTimeGap)
	case "CLPA":
		d.comMod = committee.NewCLPACommitteeModule(d.Ip_nodeTable, d.Ss, d.sl, params.DatasetFile, params.TotalDataSize, params.TxBatchSize, params.ReconfigTimeGap)
	case "Broker":
		d.comMod = committee.NewBrokerCommitteeMod(d.Ip_nodeTable, d.Ss, d.sl, params.DatasetFile, params.TotalDataSize, params.TxBatchSize)
	default:
    relay := committee.NewRelayCommitteeModule(
        d.Ip_nodeTable,
        d.Ss,
        d.sl,
        params.DatasetFile,
        params.TotalDataSize,
        params.TxBatchSize,
    )
    relay.AeroClient = d.AeroClient     // ✅ attach AeroClient
    d.comMod = relay

	}

	d.testMeasureMods = make([]measure.MeasureModule, 0)
	for _, mModName := range measureModNames {
		switch mModName {
		case "TPS_Relay":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestModule_avgTPS_Relay())
		case "TPS_Broker":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestModule_avgTPS_Broker())
		case "TCL_Relay":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestModule_TCL_Relay())
		case "TCL_Broker":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestModule_TCL_Broker())
		case "CrossTxRate_Relay":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestCrossTxRate_Relay())
		case "CrossTxRate_Broker":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestCrossTxRate_Broker())
		case "TxNumberCount_Relay":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestTxNumCount_Relay())
		case "TxNumberCount_Broker":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestTxNumCount_Broker())
		case "Tx_Details":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestTxDetail())
		default:
		}
	}
}

// Supervisor received the block information from the leaders, and handle these
// message to measure the performances.
func (d *Supervisor) handleBlockInfos(content []byte) {
    bim := new(message.BlockInfoMsg)
    err := json.Unmarshal(content, bim)
    if err != nil {
        log.Panic()
    }

    if bim.BlockBodyLength == 0 {
        d.Ss.StopGap_Inc()
    } else {
        d.Ss.StopGap_Reset()
    }

    d.comMod.HandleBlockInfo(bim)

    // measure update
    for _, measureMod := range d.testMeasureMods {
        measureMod.UpdateMeasureRecord(bim)
    }

    // === AERO state aggregation ===
    if d.AeroStateCollector != nil {
        d.AeroStateCollector.Update(bim)
    }
    // NOTE: do not call d.AeroClient.RequestAction() here — AEROStateCollector.sendState already requests action.
    // (remove or comment out the duplicated RequestAction block below)
}



// read transactions from dataFile. When the number of data is enough,
// the Supervisor will do re-partition and send partitionMSG and txs to leaders.
func (d *Supervisor) SupervisorTxHandling() {
	d.comMod.MsgSendingControl()
	// TxHandling is end
	for !d.Ss.GapEnough() { // wait all txs to be handled
		time.Sleep(time.Second)
	}
	// send stop message
	stopmsg := message.MergeMessage(message.CStop, []byte("this is a stop message~"))
	d.sl.Slog.Println("Supervisor: now sending cstop message to all nodes")
	for sid := uint64(0); sid < d.ChainConfig.ShardNums; sid++ {
		for nid := uint64(0); nid < d.ChainConfig.Nodes_perShard; nid++ {
			networks.TcpDial(stopmsg, d.Ip_nodeTable[sid][nid])
		}
	}
	// make sure all stop messages are sent.
	time.Sleep(time.Duration(params.Delay+params.JitterRange+3) * time.Millisecond)

	d.sl.Slog.Println("Supervisor: now Closing")
	d.listenStop = true
	d.CloseSupervisor()
}

// handle message. only one message to be handled now
func (d *Supervisor) handleMessage(msg []byte) {
	msgType, content := message.SplitMessage(msg)
	switch msgType {
	case message.CBlockInfo:
		d.handleBlockInfos(content)
		// add codes for more functionality
	default:
		d.comMod.HandleOtherMessage(msg)
		for _, mm := range d.testMeasureMods {
			mm.HandleExtraMessage(msg)
		}
	}
}

func (d *Supervisor) handleClientRequest(con net.Conn) {
	defer con.Close()
	clientReader := bufio.NewReader(con)
	for {
		clientRequest, err := clientReader.ReadBytes('\n')
		switch err {
		case nil:
			d.tcpLock.Lock()
			d.handleMessage(clientRequest)
			d.tcpLock.Unlock()
		case io.EOF:
			log.Println("client closed the connection by terminating the process")
			return
		default:
			log.Printf("error: %v\n", err)
			return
		}
	}
}

func (d *Supervisor) TcpListen() {
	ln, err := net.Listen("tcp", d.IPaddr)
	if err != nil {
		log.Panic(err)
	}
	d.tcpLn = ln
	for {
		conn, err := d.tcpLn.Accept()
		if err != nil {
			return
		}
		go d.handleClientRequest(conn)
	}
}

// close Supervisor, and record the data in .csv file
func (d *Supervisor) CloseSupervisor() {
    if d.AeroClient != nil {
        d.AeroClient.Close()
    }

    d.sl.Slog.Println("Closing...")
    
    // Create results directory
    outDir := filepath.Join("results", "AERO")
    if err := ensureDir(outDir); err != nil {  // Using the existing ensureDir
        log.Printf("[ERROR] Failed to create results directory: %v", err)
    }

    // Save metrics to CSV
    resultsFile := filepath.Join(outDir, "final_metrics.csv")
    f, err := os.OpenFile(resultsFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
    if err != nil {
        log.Printf("[ERROR] Failed to open results file: %v", err)
        return
    }
    defer f.Close()

    // Collect metrics
    var metrics = make(map[string]float64)
    for _, measureMod := range d.testMeasureMods {
        name := measureMod.OutputMetricName()
        records, _ := measureMod.OutputRecord()
        if len(records) > 0 {
            metrics[name] = records[0]
            d.sl.Slog.Printf("%s: %.6f\n", name, records[0])
        }
    }

    // Write metrics to CSV
    timestamp := time.Now().Unix()
    _, err = fmt.Fprintf(f, "%d,%.6f,%.6f,%.6f\n",
        timestamp,
        metrics["Average_TPS"],
        metrics["CrossTxRate"],
        metrics["TCL"])
    
    if err != nil {
        log.Printf("[ERROR] Failed to write metrics: %v", err)
    } else {
        log.Printf("[AERO] Saved final metrics to %s", resultsFile)
    }

    // Write metrics to CSV (append a "final_metrics" line compatible with plot_metrics.py)
    tps := metrics["Average_TPS"]
    lat := metrics["TCL"]           // or metrics["Latency"] if you have one
    cross := metrics["CrossTxRate"]
    total := metrics["Total_Tx"]    // optional, may be 0

    if _, err := fmt.Fprintf(f, "final_metrics,%.6f,%.6f,%.6f,%.0f\n", tps, lat, cross, total); err != nil {
        log.Printf("[ERROR] Failed to write final_metrics: %v", err)
    } else {
        log.Printf("[AERO] Saved final metrics to %s", resultsFile)
    }

    networks.CloseAllConnInPool()
    d.tcpLn.Close()
}
