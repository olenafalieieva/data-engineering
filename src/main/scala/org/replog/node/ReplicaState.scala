package org.replog.node

import org.replog.dto.Message

import java.util.logging.Logger
import scala.collection.mutable

// Master-side view of one secondary: its health status and the messages it has not acknowledged yet
final class ReplicaState(val slaveId: String, unhealthyAfterFailures: Int) {
  private val logger = Logger.getLogger(classOf[ReplicaState].getName)
  private val lock = new Object
  private var status: HealthStatus = HealthStatus.Healthy
  private var consecutiveFailures = 0
  // Ordered by sequence so retries replay messages in the order the master assigned them
  private val pending = mutable.TreeMap.empty[Long, Message]
  // When each pending message was last sent without an error. A message whose last send failed has no entry
  private val lastSent = mutable.Map.empty[Long, Long]

  def currentStatus: HealthStatus = lock.synchronized(status)

  def enqueue(message: Message): Unit = lock.synchronized {
    pending(message.sequence) = message
  }

  def markSent(sequence: Long, sentAtMs: Long): Unit = lock.synchronized {
    lastSent(sequence) = sentAtMs
  }

  def markFailed(sequence: Long): Unit = lock.synchronized {
    lastSent.remove(sequence)
  }

  // Pending messages with no ACK yet that are either failed or were sent at least retryAfterMs ago, in sequence order
  def dueForRetry(nowMs: Long, retryAfterMs: Long): List[Message] = lock.synchronized {
    pending.values.filter(message => lastSent.get(message.sequence).forall(nowMs - _ >= retryAfterMs)).toList
  }

  def acknowledge(sequence: Long): Unit = lock.synchronized {
    pending.remove(sequence)
    lastSent.remove(sequence)
  }

  def recordSuccess(): Unit = lock.synchronized {
    consecutiveFailures = 0
    changeStatus(HealthStatus.Healthy)
  }

  def recordFailure(): Unit = lock.synchronized {
    consecutiveFailures += 1
    changeStatus(
      if (consecutiveFailures >= unhealthyAfterFailures) HealthStatus.Unhealthy
      else HealthStatus.Suspected
    )
  }

  private def changeStatus(newStatus: HealthStatus): Unit =
    if (status != newStatus) {
      logger.info(s"[master] Secondary $slaveId: $status -> $newStatus")
      status = newStatus
    }
}
