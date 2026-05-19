# Fault Tolerance Test

## Test procedure

1. Cluster started with 3 brokers (kafka1, kafka2, kafka3)
2. Topic `sensor-events` created with 3 partitions, replication factor 3
3. Stop one broker, observe leader re-election
4. Restart broker, verify cluster health

## Before stopping broker

```
Topic: sensor-events	Partition: 0	Leader: 1	Replicas: 1,2,3	Isr: 1,2,3
Topic: sensor-events	Partition: 1	Leader: 2	Replicas: 2,3,1	Isr: 2,3,1
Topic: sensor-events	Partition: 2	Leader: 3	Replicas: 3,1,2	Isr: 3,1,2
```

All three partitions have leaders distributed across the three brokers. All replicas are in-sync (ISR includes all three brokers).

## After stopping kafka3

Command: `docker stop kafka3`

```
Topic: sensor-events	Partition: 0	Leader: 1	Replicas: 1,2,3	Isr: 1,2
Topic: sensor-events	Partition: 1	Leader: 2	Replicas: 2,3,1	Isr: 2,1
Topic: sensor-events	Partition: 2	Leader: 1	Replicas: 3,1,2	Isr: 1,2
```

Partition 2 leadership moved from broker 3 to broker 1. ISR for all partitions dropped to 2 (broker 3 removed). The cluster remains operational with 2 out of 3 brokers, satisfying `min.insync.replicas=2`. Producers with `acks=all` can still write successfully.

## After restarting kafka3

Command: `docker start kafka3`

```
Topic: sensor-events	Partition: 0	Leader: 1	Replicas: 1,2,3	Isr: 1,2,3
Topic: sensor-events	Partition: 1	Leader: 2	Replicas: 2,3,1	Isr: 2,3,1
Topic: sensor-events	Partition: 2	Leader: 3	Replicas: 3,1,2	Isr: 3,1,2
```

Broker 3 rejoined the cluster and caught up with all partitions. ISR restored to 3 for all partitions. Leadership for partition 2 moved back to broker 3 (preferred leader).

## Conclusion

The 3-broker KRaft Kafka cluster correctly handles single-broker failure. With `replication-factor=3` and `min.insync.replicas=2`, the system tolerates one broker failure while maintaining write availability. Leader re-election occurs automatically within seconds. The cluster self-heals when the failed broker rejoins.
