# Future Work

The work presented in this thesis extends BlockEmulator with an AERO-inspired adaptive account-placement mechanism and introduces AERO-Plus, a PPO-based controller for controlled prefix-group migration in a sharded blockchain. The implementation follows the main motivation of SPRING and AERO: cross-shard transactions and uneven shard workloads are major causes of reduced throughput in sharded blockchain systems, and reinforcement learning can be used to make placement or migration decisions from observed workload behavior. At the same time, this thesis adapts those ideas to the constraints of BlockEmulator, PBFT consensus, and the Relay cross-shard transaction protocol. The resulting system improves the practical execution metrics of the emulator, but it also exposes several directions where the design can be extended.

In the current evaluation, AERO-Plus improves final throughput and latency compared with the Basic AERO-inspired profile. Across the three thesis seeds, final throughput increases from `116.0539` TPS to `135.3200` TPS, while final latency decreases from `1278.6522` ms to `1063.7299` ms. The number of accepted migrations is also reduced from `83.3333` to `45.3333` on average, and boundary waiting time decreases from `2232.1277` seconds to `1810.8110` seconds. These results show that the constrained reward and faster safe-drain mechanism reduce migration churn and waiting overhead. However, the cross-shard transaction ratio remains slightly higher for AERO-Plus than for the Basic AERO-inspired profile. This tradeoff suggests that future work should not only improve throughput, but also strengthen the relationship between migration decisions, cross-shard reduction, and load balance.

## Adaptive Migration Granularity

The first direction is to make the migration granularity adaptive. SPRING formulates state placement as a reinforcement-learning problem, while AERO reduces the action space by migrating account groups rather than treating every account independently. This thesis follows the same general idea, but uses a fixed prefix-group representation based on the first hexadecimal address prefix and the original home shard. This design is simple, reproducible, and compatible with BlockEmulator, but it is not always the best granularity for every workload.

Future work can introduce hierarchical migration groups. For example, the system could start with coarse prefix groups and then split only the most active or most ambiguous groups into finer prefixes. Conversely, inactive fine-grained groups could be merged to reduce management overhead. A policy could learn not only whether to migrate, but also at what granularity to migrate. This would combine the scalability advantage of AERO-style grouped migration with the precision of finer state placement. Such a design may reduce unnecessary movement of large account groups while still allowing the system to colocate heavily interacting accounts.

## Complete State-Migration Protocol

The current implementation changes routing through a synchronized prefix-to-shard map and applies migrations only at safe batch boundaries. This is appropriate for an emulator-based thesis implementation, but it is still a simplified version of a complete blockchain migration protocol. A future system should implement explicit migration transactions similar to the AEROChain design, including state locking, migration ordering, ownership-version updates, and verifiable state transfer between shards.

This extension would make the system closer to a deployable sharded blockchain. It would also allow the evaluation to measure real migration overhead more directly, including state serialization cost, network transfer cost, additional consensus cost, and the delay introduced by migration confirmation. Instead of treating migration cost only as a relative traffic-based penalty, future work could measure and model the actual resources consumed by migration. This would make the reward function more realistic and would help identify when a migration is beneficial after its full execution cost is considered.

## Lower-Latency Safe Migration Boundaries

AERO-Plus reduces waiting overhead by using a faster safe-drain mechanism, but migration is still restricted to batch boundaries. This design preserves consistency, yet it can delay useful placement changes when the workload changes quickly. Future work can investigate lower-latency migration boundaries that do not require waiting for a full batch to drain.

One possible approach is to use versioned routing maps. Transactions injected under routing version `v` would continue to complete under that version, while new transactions could use version `v+1` after a migration is committed. Shards would keep enough metadata to distinguish old and new ownership rules until all in-flight transactions from the older version are complete. This would allow migration to overlap with normal transaction processing, reducing idle waiting while still preventing sender and recipient shards from disagreeing about account ownership.

## Decentralized and Multi-Agent Control

The current PPO controller is centralized in the supervisor. This makes the implementation easier to test and allows the agent to observe a global state summary. However, a real sharded blockchain may not have a fully trusted or globally informed supervisor. SPRING discusses reinforcement learning for state placement in a sharding context, and AERO motivates practical account migration; a natural next step is to study decentralized or multi-agent variants of AERO-Plus.

In a decentralized design, each shard could maintain a local agent that observes local load, local cross-shard traffic, and candidate account groups. A coordination layer would then combine local proposals and reject migrations that create global imbalance or safety violations. Another option is federated training, where each shard trains from local experience while periodically sharing model updates. This direction would test whether the benefits of AERO-Plus can be preserved without relying on a single supervisor-side decision point.

## Improved Reward Design and Constrained Optimization

The constrained reward used by AERO-Plus improves throughput and latency, but the evaluation shows that it can tolerate a slightly higher cross-shard transaction ratio. Future work should therefore treat the reward as a multi-objective constrained optimization problem rather than a fixed weighted sum. Throughput, latency, cross-shard ratio, load balance, migration cost, and safety should be represented as separate objectives or constraints.

Several reinforcement-learning methods are suitable for this direction. A Lagrangian constrained-RL formulation could maximize throughput while enforcing an upper bound on cross-shard ratio or shard-load imbalance. A Pareto-front analysis could expose the tradeoff between throughput improvement and cross-shard reduction. The reward could also include tail latency, relay backlog, pending migration age, and per-shard queue length. These terms would align the agent more closely with user-facing performance and could prevent policies that improve average throughput while leaving some shards or transactions with poor latency.

## Predictive Workload-Aware Migration

The current policy reacts to recent workload observations. This is reasonable for a first implementation, but account interactions in blockchain workloads often have temporal structure. Future work can add predictive models that forecast near-future interaction patterns before deciding whether migration is worthwhile. This direction is consistent with the motivation of both SPRING and AERO, where the goal is to place or migrate state according to workload behavior rather than static address hashing.

A predictive AERO-Plus variant could use temporal graph features, recurrent models, or graph neural networks to estimate which account groups are likely to interact in the next window. The migration policy could then prefer candidates whose expected future benefit is high enough to amortize migration cost. This would be especially useful for bursty workloads, where reacting after a hot pattern appears may be too late. Prediction could also reduce unnecessary migrations by distinguishing short-lived spikes from stable interaction patterns.

## Broader Experimental Validation

The thesis experiments use a controlled BlockEmulator configuration with fixed shard count, node count, block size, injection speed, and selected Ethereum transaction traces. Future work should evaluate the method under a wider range of conditions. Important dimensions include the number of shards, the number of nodes per shard, consensus parameters, block interval, block size, transaction injection rate, prefix length, migration budget, cooldown length, and workload size.

The evaluation should also include additional workloads. Real blockchain traces from different time periods may have different locality, burstiness, and account-interaction structure. Synthetic workloads can be useful for stress testing because they allow controlled changes in skew, temporal drift, and adversarial behavior. Reporting confidence intervals, statistical tests, and ablation studies would make the conclusions stronger. In particular, future work should isolate the effects of reward design, migration budget, safe-drain strategy, prefix granularity, and candidate-ranking logic.

## Cross-Shard Protocol Co-Design

This thesis evaluates adaptive account placement with the Relay cross-shard transaction protocol used by BlockEmulator. Relay makes cross-shard transactions more expensive because a transaction may require source-side processing, relay communication, and destination-side processing. Therefore, account placement has a direct effect on throughput and latency. However, other cross-shard protocols may interact differently with migration.

Future work can combine AERO-Plus with alternative cross-shard mechanisms, such as broker-based execution, asynchronous receipt protocols, or hybrid relay-broker designs. The migration policy may need to change depending on the cost model of the cross-shard protocol. For example, if broker nodes reduce the cost of some cross-shard interactions, the agent may prefer different migrations than it would under Relay. Co-designing account migration and cross-shard execution could produce better results than optimizing placement alone.

## Security, Robustness, and Incentive Analysis

Adaptive migration creates new security and incentive questions. An attacker might generate transactions that make a malicious migration appear beneficial, overload a target shard, or cause repeated migration churn. A future system should analyze whether the migration policy can be manipulated by adversarial workloads. It should also study how migration decisions interact with transaction fees, validator incentives, and shard fairness.

Formal safety and liveness analysis is another important direction. The current implementation uses supervisor-side validation, cooldowns, reversal protection, target-load checks, and safe boundaries. Future work should prove which consistency properties are guaranteed by these mechanisms and which assumptions are required. For a deployable blockchain, it would be necessary to show that migrations cannot cause lost state, double execution, inconsistent routing, or permanent transaction blocking.

## Online Training and Transfer Learning

The current system uses PPO checkpoints trained for the thesis experiment profiles. Future work can improve sample efficiency and generalization through offline pretraining, transfer learning, and curriculum learning. Historical blockchain traces could be used to pretrain a policy before online execution. The policy could then be fine-tuned in the emulator or in a live test network.

Transfer learning is especially relevant when the number of shards or workload distribution changes. A policy trained on four shards may not directly generalize to eight or sixteen shards. Future work can design shard-count-invariant observations, graph-based policy networks, or parameter-sharing architectures that allow one learned policy to operate across different network sizes. This would make the approach more practical for systems whose topology changes over time.

## Measurement and Reproducibility Improvements

Future evaluations should include richer system-level metrics. In addition to final TPS, final latency, cross-shard ratio, load variance, migration count, and boundary waiting time, the system should report latency distributions such as median, p95, and p99 confirmation latency. It should also measure relay backlog, per-shard transaction queues, CPU usage, memory usage, network traffic, and migration-application time. These metrics would make it easier to explain why a policy improves or harms performance.

The experiment pipeline can also be made more reproducible. Future work should provide a standardized run manifest, automatic artifact validation, deterministic seed control, and scripts for producing all thesis figures from raw results. Containerized deployment would reduce environmental differences between machines. A public benchmark suite for adaptive sharding policies would make it possible to compare AERO-Plus, SPRING-style state placement, AERO-style migration, static hashing, CLPA, broker-based approaches, and no-migration baselines under the same workload and execution settings.

## Summary

The main conclusion from this thesis is that reinforcement-learning-guided account migration can improve the practical performance of a sharded blockchain emulator when it is constrained by safety checks, migration budgets, and safe application boundaries. The next stage of this research should move from a supervised, prefix-based emulator implementation toward a more complete adaptive sharding system. The most important future directions are adaptive migration granularity, explicit state-migration transactions, lower-latency safe migration, decentralized control, constrained multi-objective reward design, predictive workload modeling, broader evaluation, and stronger security analysis. These extensions would bring the implementation closer to the full vision suggested by SPRING and AERO while addressing the tradeoffs observed in the AERO-Plus experiments.
