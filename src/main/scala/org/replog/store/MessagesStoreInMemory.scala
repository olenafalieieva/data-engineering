package org.replog.store

import org.replog.dto.Message

import scala.collection.mutable
import scala.util.Random

final class MessagesStoreInMemory extends MessagesStore {
  private val lock = new Object
  private val messages = mutable.ArrayBuffer.empty[Message]
  private val sequences = mutable.HashSet.empty[Long]

  override def appendMsg(message: Message): Boolean = lock.synchronized {
    if (sequences.add(message.sequence)) {
      messages += message
      true
    } else {
      false
    }
  }

  override def getAll: List[Message] = lock.synchronized(messages.toList)

  override def generateId(): Int = Random.nextInt()
}
