package org.replog.store

import org.replog.dto.Message

trait MessagesStore {
  // Stores the message unless one with the same sequence is already present; returns false for a duplicate
  def appendMsg(message: Message): Boolean

  def getAll: List[Message]

  def generateId(): Int
}
