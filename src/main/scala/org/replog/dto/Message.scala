package org.replog.dto

import upickle.default.{ReadWriter, macroRW}

// The sequence is assigned by the master; secondaries apply messages in this order and use it to drop duplicates
final case class Message(id: Int, sequence: Long, content: String, writeConcern: Int)

object Message {
  implicit val rw: ReadWriter[Message] = macroRW
}
