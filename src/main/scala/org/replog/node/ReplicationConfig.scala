package org.replog.node

// heartbeatIntervalMs: how often the master checks each secondary; a message with no ACK after two of these is resent
// unhealthyAfterFailures: consecutive failed checks or sends before a secondary is Unhealthy
// suspectedRetryEvery: while Suspected, pending messages are retried every this many heartbeat intervals (2 = twice as slow)
// requestTimeoutMs: how long a message send may wait for the secondary's reply; a send that times out counts as failed
final case class ReplicationConfig(
    heartbeatIntervalMs: Long = 1000L,
    unhealthyAfterFailures: Int = 3,
    suspectedRetryEvery: Int = 2,
    requestTimeoutMs: Long = 50000L
)
