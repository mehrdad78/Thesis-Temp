package params

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
)

var (
	// The following parameters can be set in main.go.
	// default values:
	NodesInShard = 4 // \# of Nodes in a shard.
	ShardNum     = 4 // \# of shards.
)

// consensus layer & output file path
var (
	ConsensusMethod = 0 // ConsensusMethod an Integer, which indicates the choice ID of methods / consensuses. Value range: [0, 4), representing [CLPA_Broker, CLPA, Broker, Relay]"

	PbftViewChangeTimeOut = 10000 // The view change threshold of pbft. If the process of PBFT is too slow, the view change mechanism will be triggered.

	Block_Interval = 5000 // The time interval for generating a new block

	MaxBlockSize_global = 2000  // The maximum number of transactions a block contains
	BlocksizeInBytes    = 20000 // The maximum size (in bytes) of block body
	UseBlocksizeInBytes = 0     // Use blocksizeInBytes as the blocksize measurement if '1'.

	InjectSpeed   = 2000   // The speed of transaction injection
	TotalDataSize = 160000 // The total number of txs to be injected
	TxBatchSize   = 16000  // The supervisor read a batch of txs then send them. The size of a batch is 'TxBatchSize'

	BrokerNum            = 10 // The # of Broker accounts used in Broker / CLPA_Broker.
	RelayWithMerkleProof = 0  // When using a consensus about "Relay", nodes will send Tx Relay with proof if "RelayWithMerkleProof" = 1

	ExpDataRootDir     = "expTest"                     // The root dir where the experimental data should locate.
	DataWrite_path     = ExpDataRootDir + "/result/"   // Measurement data result output path
	LogWrite_path      = ExpDataRootDir + "/log"       // Log output path
	DatabaseWrite_path = ExpDataRootDir + "/database/" // database write path

	SupervisorAddr = "127.0.0.1:18800"        // Supervisor ip address
	DatasetFile    = `./selectedTxs_300K.csv` // The raw BlockTransaction data path

	ReconfigTimeGap = 50 // The time gap between epochs. This variable is only used in CLPA / CLPA_Broker now.

	AEROModeEnabled         = 1  // Enable AERO mode (repeated epochs): 0 = disabled, 1 = enabled
	AEROModeEpochs          = 10 // Number of epochs to repeat transactions in AERO mode (currently unused; reserved for future repeated-injection mode)
	AEROBlocksPerShardEpoch = 10 // Number of committed leader blocks per shard in one AERO epoch
	AEROTopKPrefixes        = 16 // Number of prefix candidates exposed to the RL agent
	AERORunDir              = "" // Filled at runtime by the supervisor

	// Migration safety parameters (overridable via paramsConfig.json)
	AEROMigrationCooldown        = 16     // Normal cooldown between migrations of the same prefix (epochs)
	AEROReversalCooldown         = 48     // Cooldown before a direct reversal migration is allowed (epochs)
	AEROMaxPendingMigrations     = 8      // Maximum migrations queued per batch boundary
	AEROMinMigrationGainFraction = 0.0025 // Minimum CSTX reduction relative to the current window
	AEROFastDrainEnabled         = 1      // Accept the consecutive-empty-block threshold as a safe boundary

	// Run identity — filled from environment variables at startup
	AEROExperimentProfile = "" // baseline or plus; captured in run_config.json
	AERORewardMode        = "" // AERO_REWARD_MODE env var; captured in run_config.json
	AEROPPOSeed           = 0  // AERO_PPO_SEED env var; captured in run_config.json
)

// network layer
var (
	Delay       int // The delay of network (ms) when sending. 0 if delay < 0
	JitterRange int // The jitter range of delay (ms). Jitter follows a uniform distribution. 0 if JitterRange < 0.
	Bandwidth   int // The bandwidth limit (Bytes). +inf if bandwidth < 0
)

// read from file
type globalConfig struct {
	ConsensusMethod int `json:"ConsensusMethod"`

	PbftViewChangeTimeOut int `json:"PbftViewChangeTimeOut"`

	ExpDataRootDir string `json:"ExpDataRootDir"`

	BlockInterval int `json:"Block_Interval"`

	BlocksizeInBytes    int `json:"BlocksizeInBytes"`
	MaxBlockSizeGlobal  int `json:"BlockSize"`
	UseBlocksizeInBytes int `json:"UseBlocksizeInBytes"`

	InjectSpeed   int `json:"InjectSpeed"`
	TotalDataSize int `json:"TotalDataSize"`

	TxBatchSize          int    `json:"TxBatchSize"`
	BrokerNum            int    `json:"BrokerNum"`
	RelayWithMerkleProof int    `json:"RelayWithMerkleProof"`
	DatasetFile          string `json:"DatasetFile"`
	ReconfigTimeGap      int    `json:"ReconfigTimeGap"`

	Delay       int `json:"Delay"`
	JitterRange int `json:"JitterRange"`
	Bandwidth   int `json:"Bandwidth"`

	AEROModeEnabled              int     `json:"AEROModeEnabled"`
	AEROModeEpochs               int     `json:"AEROModeEpochs"`
	AEROBlocksPerShardEpoch      int     `json:"AEROBlocksPerShardEpoch"`
	AEROTopKPrefixes             int     `json:"AEROTopKPrefixes"`
	AEROMigrationCooldown        int     `json:"AEROMigrationCooldown"`
	AEROReversalCooldown         int     `json:"AEROReversalCooldown"`
	AEROMaxPendingMigrations     int     `json:"AEROMaxPendingMigrations"`
	AEROMinMigrationGainFraction float64 `json:"AEROMinMigrationGainFraction"`
	AEROFastDrainEnabled         int     `json:"AEROFastDrainEnabled"`
}

func applyAEROExperimentProfile(profile string) bool {
	switch profile {
	case "":
		return true
	case "baseline":
		AEROExperimentProfile = profile
		AEROModeEnabled = 1
		AEROMaxPendingMigrations = 4
		AEROMinMigrationGainFraction = 0.0025
		AEROFastDrainEnabled = 0
		return true
	case "plus":
		AEROExperimentProfile = profile
		AEROModeEnabled = 1
		AEROMaxPendingMigrations = 2
		AEROMinMigrationGainFraction = 0.005
		AEROFastDrainEnabled = 1
		return true
	default:
		return false
	}
}

func ReadConfigFile() {
	// read configurations from paramsConfig.json
	data, err := os.ReadFile("paramsConfig.json")
	if err != nil {
		log.Fatalf("Error reading file: %v", err)
	}
	var config globalConfig
	err = json.Unmarshal(data, &config)
	if err != nil {
		log.Fatalf("Error unmarshalling JSON: %v", err)
	}

	// output configurations
	fmt.Printf("Config: %+v\n", config)

	// set configurations to params
	// consensus params
	ConsensusMethod = config.ConsensusMethod

	PbftViewChangeTimeOut = config.PbftViewChangeTimeOut

	// data file params
	ExpDataRootDir = config.ExpDataRootDir
	DataWrite_path = ExpDataRootDir + "/result/"
	LogWrite_path = ExpDataRootDir + "/log"
	DatabaseWrite_path = ExpDataRootDir + "/database/"

	Block_Interval = config.BlockInterval

	MaxBlockSize_global = config.MaxBlockSizeGlobal
	BlocksizeInBytes = config.BlocksizeInBytes
	UseBlocksizeInBytes = config.UseBlocksizeInBytes

	InjectSpeed = config.InjectSpeed
	TotalDataSize = config.TotalDataSize
	TxBatchSize = config.TxBatchSize

	BrokerNum = config.BrokerNum
	RelayWithMerkleProof = config.RelayWithMerkleProof
	DatasetFile = config.DatasetFile

	ReconfigTimeGap = config.ReconfigTimeGap

	// network params
	Delay = config.Delay
	JitterRange = config.JitterRange
	Bandwidth = config.Bandwidth

	AEROModeEnabled = config.AEROModeEnabled
	AEROModeEpochs = config.AEROModeEpochs
	if config.AEROBlocksPerShardEpoch > 0 {
		AEROBlocksPerShardEpoch = config.AEROBlocksPerShardEpoch
	}
	if config.AEROTopKPrefixes > 0 {
		AEROTopKPrefixes = config.AEROTopKPrefixes
	}
	if config.AEROMigrationCooldown > 0 {
		AEROMigrationCooldown = config.AEROMigrationCooldown
	}
	if config.AEROReversalCooldown > 0 {
		AEROReversalCooldown = config.AEROReversalCooldown
	}
	if config.AEROMaxPendingMigrations > 0 {
		AEROMaxPendingMigrations = config.AEROMaxPendingMigrations
	}
	if config.AEROMinMigrationGainFraction > 0 {
		AEROMinMigrationGainFraction = config.AEROMinMigrationGainFraction
	}
	AEROFastDrainEnabled = config.AEROFastDrainEnabled

	// Read run-identity from environment variables
	if profile := os.Getenv("AERO_EXPERIMENT_PROFILE"); !applyAEROExperimentProfile(profile) {
		log.Fatalf("Unknown AERO_EXPERIMENT_PROFILE %q; expected baseline or plus", profile)
	}
	if v := os.Getenv("AERO_REWARD_MODE"); v != "" {
		AERORewardMode = v
	}
	if v := os.Getenv("AERO_PPO_SEED"); v != "" {
		if seed, err := strconv.Atoi(v); err == nil {
			AEROPPOSeed = seed
		}
	}
}

type AEROMigration struct {
	Prefix string `json:"prefix"`
	From   int    `json:"from"`
	To     int    `json:"to"`
}
