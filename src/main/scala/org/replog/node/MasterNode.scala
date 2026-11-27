package org.replog.node

import org.replog.dto.{AppendResponse, Message}
import org.replog.network.NetworkClient
import org.replog.store.MessagesStore

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import java.util.logging.{Level, Logger}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

final class MasterNode(
    store: MessagesStore,
    networkClient: NetworkClient,
    slaveNodeIds: List[String],
    config: ReplicationConfig = ReplicationConfig()
) {
  private val logger = Logger.getLogger(classOf[MasterNode].getName)
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic
  // Sequence assignment and store insert happen under one lock, so the master's order is the total order
  private val sequenceLock = new Object
  private var nextSequence = 1L
  private val replicas: List[ReplicaState] =
    slaveNodeIds.map(new ReplicaState(_, config.unhealthyAfterFailures))

  // Started last, once the fields above are initialised. One loop per secondary, so a slow one never delays the others
  private val heartbeatLoops: List[ScheduledExecutorService] = replicas.map(startHeartbeatLoop)

  // Write concern w ranges from 1 (master only) to the number of nodes (master + all secondaries)
  def maxWriteConcern: Int = slaveNodeIds.size + 1

  def append(content: String, writeConcern: Int): AppendResponse =
    if (writeConcern < 1 || writeConcern > maxWriteConcern) {
      AppendResponse.failure(s"Write concern must be between 1 and $maxWriteConcern")
    } else {
      val message = sequenceLock.synchronized {
        val next = Message(store.generateId(), nextSequence, content, writeConcern)
        nextSequence += 1
        store.appendMsg(next)
        next
      }

      // w=1 needs no secondary ACKs; w=n waits for ACKs from n-1 secondaries
      val confirmations = 1 + replicateToSlaves(message, writeConcern - 1)
      if (confirmations >= writeConcern) {
        AppendResponse.success(message.id, confirmations)
      } else {
        AppendResponse.failure(s"Not enough confirmations. Got $confirmations, required $writeConcern")
      }
    }

  def getMessages: List[Message] = store.getAll

  def replicaStatuses: Map[String, String] =
    replicas.map(replica => replica.slaveId -> replica.currentStatus.toString).toMap

  def close(): Unit = {
    heartbeatLoops.foreach(_.shutdownNow())
    networkClient.close()
  }

  // Sends to every secondary, but returns as soon as requiredAcks have stored the message.
  // Sends that are still in flight keep running in the background.
  // Returns the number of secondary ACKs counted when the decision was made.
  // Waits for at most requestTimeoutMs; if the decision is not reached by then, the write counts as not met.
  private def replicateToSlaves(message: Message, requiredAcks: Int): Int = {
    val acks = new AtomicInteger(0)
    val failures = new AtomicInteger(0)
    val maxFailures = replicas.size - requiredAcks
    val decided = Promise[Boolean]()
    if (requiredAcks == 0) decided.trySuccess(true)

    val sends = replicas.map { replica =>
      deliver(replica, message).map { delivered =>
        if (delivered) {
          if (acks.incrementAndGet() >= requiredAcks) decided.trySuccess(true)
        } else if (failures.incrementAndGet() > maxFailures) {
          decided.trySuccess(false)
        }
      }
    }

    val satisfied = Try(Await.result(decided.future, requestTimeout * 2)).getOrElse(false)
    if (!satisfied) {
      // Let the remaining sends settle so the error reports the final ACK count, but no longer than one timeout
      Try(Await.ready(Future.sequence(sends), requestTimeout * 2))
    }
    acks.get()
  }

  // A secondary that is not Healthy is not contacted: the message is kept for the retry loop instead
  private def deliver(replica: ReplicaState, message: Message): Future[Boolean] =
    if (replica.currentStatus == HealthStatus.Healthy) {
      send(replica, message)
    } else {
      replica.enqueue(message)
      Future.successful(false)
    }

  // Sends one message and records the outcome. The message stays pending until its ACK arrives, so a send that
  // is lost without an error is also picked up by the retry loop
  private def send(replica: ReplicaState, message: Message): Future[Boolean] = {
    replica.enqueue(message)
    replica.markSent(message.sequence, System.currentTimeMillis())
    Future.unit.flatMap(_ => networkClient.appendMessage(replica.slaveId, message)).transform {
      case Success(_) =>
        replica.acknowledge(message.sequence)
        replica.recordSuccess()
        Success(true)
      case Failure(e) =>
        logger.warning(s"Failed to replicate to secondary ${replica.slaveId}: ${e.getMessage}")
        replica.markFailed(message.sequence)
        replica.recordFailure()
        Success(false)
    }
  }

  private def startHeartbeatLoop(replica: ReplicaState): ScheduledExecutorService = {
    val scheduler = Executors.newSingleThreadScheduledExecutor((task: Runnable) => {
      val thread = new Thread(task, s"master-heartbeat-${replica.slaveId}")
      thread.setDaemon(true)
      thread
    })
    var tickNumber = 0L
    scheduler.scheduleAtFixedRate(() => {
      try {
        tick(replica, tickNumber)
      } catch {
        case e: Exception => logger.log(Level.WARNING, s"Heartbeat loop for ${replica.slaveId} failed", e)
      }
      tickNumber += 1
    }, config.heartbeatIntervalMs, config.heartbeatIntervalMs, TimeUnit.MILLISECONDS)
    scheduler
  }

  // Every tick checks the secondary. Healthy secondaries get pending messages on every tick,
  // Suspected ones only every suspectedRetryEvery ticks, and Unhealthy ones are not retried at all
  private def tick(replica: ReplicaState, tickNumber: Long): Unit = {
    heartbeat(replica)
    replica.currentStatus match {
      case HealthStatus.Healthy => retryPending(replica)
      case HealthStatus.Suspected if tickNumber % config.suspectedRetryEvery == 0 => retryPending(replica)
      case _ => // Unhealthy: heartbeats keep checking for recovery, retries stop
    }
  }

  private def heartbeat(replica: ReplicaState): Unit =
    Try(Await.result(networkClient.heartbeat(replica.slaveId), heartbeatTimeout)) match {
      case Success(_) => replica.recordSuccess()
      case Failure(e) =>
        logger.fine(s"Heartbeat to ${replica.slaveId} failed: ${e.getMessage}")
        replica.recordFailure()
    }

  // Resends messages that failed or have had no ACK for retryAfterMs. Sends are not awaited, because a lost
  // message never completes and would block the loop; the secondary applies messages in sequence order anyway
  private def retryPending(replica: ReplicaState): Unit =
    replica.dueForRetry(System.currentTimeMillis(), retryAfterMs).foreach(send(replica, _))

  private def heartbeatTimeout: FiniteDuration = config.heartbeatIntervalMs.millis

  private def requestTimeout: FiniteDuration = config.requestTimeoutMs.millis

  private def retryAfterMs: Long = 2 * config.heartbeatIntervalMs
}
