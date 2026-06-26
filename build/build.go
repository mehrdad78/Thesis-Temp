package build

import (
	"blockEmulator/consensus_shard/pbft_all"
	"blockEmulator/networks"
	"blockEmulator/params"
	"blockEmulator/supervisor"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"
)

func initConfig(nid, nnm, sid, snm uint64) *params.ChainConfig {
	// Read the contents of ipTable.json
	ipMap := readIpTable("./ipTable.json")
	params.IPmap_nodeTable = ipMap
	params.SupervisorAddr = params.IPmap_nodeTable[params.SupervisorShard][0]

	// check the correctness of params
	if len(ipMap)-1 < int(snm) {
		log.Panicf("Input ShardNumber = %d, but only %d shards in ipTable.json.\n", snm, len(ipMap)-1)
	}
	for shardID := 0; shardID < len(ipMap)-1; shardID++ {
		if len(ipMap[uint64(shardID)]) < int(nnm) {
			log.Panicf("Input NodeNumber = %d, but only %d nodes in Shard %d.\n", nnm, len(ipMap[uint64(shardID)]), shardID)
		}
	}

	params.NodesInShard = int(nnm)
	params.ShardNum = int(snm)

	// init the network layer
	networks.InitNetworkTools()

	pcc := &params.ChainConfig{
		ChainID:        sid,
		NodeID:         nid,
		ShardID:        sid,
		Nodes_perShard: uint64(params.NodesInShard),
		ShardNums:      snm,
		BlockSize:      uint64(params.MaxBlockSize_global),
		BlockInterval:  uint64(params.Block_Interval),
		InjectSpeed:    uint64(params.InjectSpeed),
	}
	return pcc
}

func BuildSupervisor(nnm, snm uint64) {
	methodID := params.ConsensusMethod
	var measureMod []string
	if methodID == 0 || methodID == 2 {
		measureMod = params.MeasureBrokerMod
	} else {
		measureMod = params.MeasureRelayMod
	}
	measureMod = append(measureMod, "Tx_Details")

	pcc := initConfig(123, nnm, 123, snm)
	prepareExperimentOutput()

	lsn := new(supervisor.Supervisor)
	lsn.NewSupervisor(params.SupervisorAddr, pcc, params.CommitteeMethod[methodID], measureMod...)
	go lsn.TcpListen()
	waitForShardNodes(nnm, snm, 180*time.Second)
	warmup := time.Duration(params.Block_Interval) * time.Millisecond
	log.Printf("[AERO] waiting one PBFT block interval (%s) before transaction injection", warmup)
	time.Sleep(warmup)
	lsn.SupervisorTxHandling()
}

func prepareExperimentOutput() {
	archiveRoot := filepath.Join(params.ExpDataRootDir, "archive", time.Now().Format("run-20060102-150405"))
	rotateDir(params.LogWrite_path, filepath.Join(archiveRoot, "log"))
	rotateDir(filepath.Join(params.DataWrite_path, "supervisor_measureOutput"), filepath.Join(archiveRoot, "supervisor_measureOutput"))
	rotateDir(params.DatabaseWrite_path, filepath.Join(archiveRoot, "database"))
}

func rotateDir(src, dst string) {
	info, err := os.Stat(src)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[AERO] could not inspect %s: %v", src, err)
		}
		return
	}
	if !info.IsDir() {
		return
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		log.Printf("[AERO] could not create archive dir %s: %v", filepath.Dir(dst), err)
		return
	}
	if err := os.Rename(src, dst); err != nil {
		log.Printf("[AERO] could not archive %s to %s: %v", src, dst, err)
		return
	}
	log.Printf("[AERO] archived previous output %s to %s", src, dst)
}

func waitForShardNodes(nnm, snm uint64, maxWait time.Duration) {
	deadline := time.Now().Add(maxWait)
	nextLog := time.Now()
	for {
		missing := missingShardNodeAddrs(nnm, snm)
		if len(missing) == 0 {
			log.Printf("[AERO] all %d shard node TCP listeners are reachable", nnm*snm)
			return
		}
		if time.Now().After(deadline) {
			log.Printf("[AERO] timeout waiting for shard nodes; missing %d listeners: %v", len(missing), missing)
			return
		}
		if time.Now().After(nextLog) {
			log.Printf("[AERO] waiting for %d shard node TCP listeners: %v", len(missing), missing)
			nextLog = time.Now().Add(5 * time.Second)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func missingShardNodeAddrs(nnm, snm uint64) []string {
	missing := make([]string, 0)
	for sid := uint64(0); sid < snm; sid++ {
		for nid := uint64(0); nid < nnm; nid++ {
			addr := params.IPmap_nodeTable[sid][nid]
			conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
			if err != nil {
				missing = append(missing, addr)
				continue
			}
			_ = conn.Close()
		}
	}
	return missing
}

func BuildNewPbftNode(nid, nnm, sid, snm uint64) {
	methodID := params.ConsensusMethod
	worker := pbft_all.NewPbftNode(sid, nid, initConfig(nid, nnm, sid, snm), params.CommitteeMethod[methodID])
	go worker.TcpListen()
	waitForShardNodes(nnm, snm, 180*time.Second)
	log.Printf("[AERO] S%dN%d PBFT node readiness complete", sid, nid)
	time.Sleep(2 * time.Second)
	worker.Propose()
}
