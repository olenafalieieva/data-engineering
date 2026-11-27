package org.replog.network

import org.replog.dto.Message

import scala.concurrent.Future

trait NetworkClient {
  // Completes when the secondary has stored the message; fails if it could not be reached or did not ACK
  def appendMessage(slaveNodeId: String, message: Message): Future[Unit]

  // Completes when the secondary answers its health check; fails if it does not
  def heartbeat(slaveNodeId: String): Future[Unit]

  def close(): Unit
}
