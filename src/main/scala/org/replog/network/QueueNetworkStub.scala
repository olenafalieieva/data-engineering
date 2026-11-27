package org.replog.network

import org.replog.dto.Message

import java.util.concurrent.{ConcurrentHashMap, Executors, LinkedBlockingQueue, TimeUnit}
import scala.collection.concurrent.TrieMap
import scala.collection.mutable
import scala.concurrent.{Future, Promise}

// Test harness: each secondary gets a queue of deliveries that its listener thread consumes and acknowledges
final class QueueNetworkStub(slaveNodeIds: String*) extends NetworkClient {
  private val queues: Map[String, LinkedBlockingQueue[Delivery]] =
    slaveNodeIds.map(id => id -> new LinkedBlockingQueue[Delivery]()).toMap
  // Per slave, how many deliveries to hold back before releasing them reversed
  private val reorderCounts = mutable.Map.empty[String, Int]
  private val heldDeliveries = mutable.Map.empty[String, mutable.ListBuffer[Delivery]]
  private val unavailable = ConcurrentHashMap.newKeySet[String]()
  private val droppedLinks = ConcurrentHashMap.newKeySet[String]()
  private val linkDelays = TrieMap.empty[String, Long]
  private val attempts = new ConcurrentHashMap[String, java.util.concurrent.atomic.AtomicInteger]()
  // Delivers link-delayed messages once their delay has passed
  private val linkScheduler = Executors.newSingleThreadScheduledExecutor((task: Runnable) => {
    val thread = new Thread(task, "stub-link-delay")
    thread.setDaemon(true)
    thread
  })
  @volatile private var closed = false

  override def appendMessage(slaveNodeId: String, message: Message): Future[Unit] = {
    attempts.computeIfAbsent(slaveNodeId, _ => new java.util.concurrent.atomic.AtomicInteger()).incrementAndGet()
    if (closed) {
      Future.failed(new IllegalStateException("Network stub is closed"))
    } else if (unavailable.contains(slaveNodeId)) {
      Future.failed(new java.net.ConnectException(s"$slaveNodeId is unavailable"))
    } else {
      queues.get(slaveNodeId) match {
        case None => Future.failed(new IllegalArgumentException(s"Unknown slave node: $slaveNodeId"))
        case Some(queue) =>
          // The future completes only when the receiver acks the delivery, so the master waits for the store
          val delivery = Delivery(message, Promise[Unit]())
          if (droppedLinks.contains(slaveNodeId)) {
            // Lost on the link: no error and no ACK, so only the master's retry loop can recover it
          } else {
            linkDelays.get(slaveNodeId) match {
              case Some(delayMs) =>
                linkScheduler.schedule(new Runnable {
                  override def run(): Unit = enqueue(slaveNodeId, queue, delivery)
                }, delayMs, TimeUnit.MILLISECONDS)
              case None => enqueue(slaveNodeId, queue, delivery)
            }
          }
          delivery.ack.future
      }
    }
  }

  // Health checks are answered by the stub directly, not through the delivery queue,
  // just as the secondary's HTTP health endpoint does not wait behind a slow append
  override def heartbeat(slaveNodeId: String): Future[Unit] =
    if (unavailable.contains(slaveNodeId)) {
      Future.failed(new java.net.ConnectException(s"$slaveNodeId is unavailable"))
    } else {
      Future.unit
    }

  override def close(): Unit = {
    closed = true
    linkScheduler.shutdownNow()
  }

  // Simulates a crashed or partitioned secondary: appends and heartbeats fail until it is made available again
  def setUnavailable(slaveNodeId: String, isUnavailable: Boolean): Unit =
    if (isUnavailable) unavailable.add(slaveNodeId) else unavailable.remove(slaveNodeId)

  // Silently loses every delivery to the secondary until removeDrop: no error and no ACK
  def dropMessage(slaveNodeId: String): Unit = droppedLinks.add(slaveNodeId)

  def removeDrop(slaveNodeId: String): Unit = droppedLinks.remove(slaveNodeId)

  // Holds every delivery to the secondary on the link for delayMs before the secondary receives it
  def setDelay(slaveNodeId: String, delayMs: Long): Unit = linkDelays.put(slaveNodeId, delayMs)

  def removeDelay(slaveNodeId: String): Unit = linkDelays.remove(slaveNodeId)

  // Number of append requests the master has sent to this secondary, including failed and lost ones
  def appendAttempts(slaveNodeId: String): Int =
    Option(attempts.get(slaveNodeId)).map(_.get()).getOrElse(0)

  // Holds the next messagesCount deliveries to the slave, then delivers them in reverse order
  def reorderMessages(slaveNodeId: String, messagesCount: Int): Unit = synchronized {
    reorderCounts(slaveNodeId) = messagesCount
    heldDeliveries(slaveNodeId) = mutable.ListBuffer.empty
  }

  def receive(slaveNodeId: String): Delivery = queues(slaveNodeId).take()

  private def enqueue(slaveNodeId: String, queue: LinkedBlockingQueue[Delivery], delivery: Delivery): Unit = synchronized {
    heldDeliveries.get(slaveNodeId) match {
      case None => queue.offer(delivery)
      case Some(held) =>
        held += delivery
        if (held.size >= reorderCounts(slaveNodeId)) {
          held.reverse.foreach(queue.offer)
          heldDeliveries.remove(slaveNodeId)
          reorderCounts.remove(slaveNodeId)
        }
    }
  }
}

final case class Delivery(message: Message, ack: Promise[Unit]) {
  def acknowledge(): Unit = ack.trySuccess(())
}
