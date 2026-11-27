package org.replog.node

import org.replog.dto.Message
import org.replog.store.MessagesStore

import java.util.logging.Logger
import scala.annotation.tailrec
import scala.collection.mutable

final class SecondaryNode(val nodeId: String, store: MessagesStore, initialDelayMs: Long = 0L) {
  private val logger = Logger.getLogger(classOf[SecondaryNode].getName)
  @volatile private var _delayMs = initialDelayMs

  // Messages are applied to the store only in sequence order; early arrivals wait in pending
  private val orderLock = new Object
  private var nextSequence = 1L
  private val pending = mutable.TreeMap.empty[Long, Message]

  def delayMs: Long = _delayMs

  def delayMs_=(ms: Long): Unit = _delayMs = ms

  // Returns false if the message was not accepted (interrupted during the delay), so the caller must not ACK it
  def append(message: Message): Boolean =
    if (delayMs > 0 && !sleep(delayMs)) {
      logger.warning(s"[$nodeId] Interrupted during delay, dropping message: ${message.id}")
      false
    } else {
      applyInOrder(message)
      true
    }

  // Duplicates (for example from a retry whose ACK was lost) are dropped by sequence, so each message is stored once
  private def applyInOrder(message: Message): Unit = orderLock.synchronized {
    val sequence = message.sequence
    if (sequence < nextSequence) {
      logger.fine(s"[$nodeId] Duplicate message ignored, sequence $sequence")
    } else if (sequence > nextSequence) {
      if (pending.contains(sequence)) {
        logger.fine(s"[$nodeId] Duplicate message ignored, sequence $sequence")
      } else {
        pending(sequence) = message
        logger.info(s"[$nodeId] Buffered message $sequence, waiting for $nextSequence")
      }
    } else {
      store.appendMsg(message)
      nextSequence += 1
      logger.info(s"[$nodeId] Received and stored message: ${message.id}")
      drainPending()
    }
  }

  @tailrec
  private def drainPending(): Unit = pending.remove(nextSequence) match {
    case Some(message) =>
      store.appendMsg(message)
      nextSequence += 1
      drainPending()
    case None =>
  }

  private def sleep(ms: Long): Boolean =
    try {
      Thread.sleep(ms)
      true
    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        false
    }

  def getMessages: List[Message] = store.getAll
}
