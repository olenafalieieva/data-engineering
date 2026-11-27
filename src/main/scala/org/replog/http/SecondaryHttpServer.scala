package org.replog.http

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.replog.dto.Message
import org.replog.http.HttpSupport._
import org.replog.node.SecondaryNode
import upickle.default.{read, write}

import java.net.InetSocketAddress
import java.util.concurrent.{ExecutorService, Executors}
import java.util.logging.Logger

final class SecondaryHttpServer(port: Int, slaveNode: SecondaryNode) {
  private val logger = Logger.getLogger(classOf[SecondaryHttpServer].getName)
  private val server = HttpServer.create(new InetSocketAddress(port), 0)
  private val pool: ExecutorService = Executors.newFixedThreadPool(10)

  server.createContext("/append", (exchange: HttpExchange) => route(exchange, "POST")(handleAppend))
  server.createContext("/list", (exchange: HttpExchange) => route(exchange, "GET")(handleList))
  server.createContext("/health", (exchange: HttpExchange) => route(exchange, "GET")(handleHealth))
  server.setExecutor(pool)

  // 500 tells the master the message was not stored, so it stays pending and is sent again
  private def handleAppend(exchange: HttpExchange): Unit =
    if (slaveNode.append(read[Message](readBody(exchange)))) sendEmpty(exchange, 200)
    else sendEmpty(exchange, 500)

  private def handleList(exchange: HttpExchange): Unit =
    sendJson(exchange, 200, write(slaveNode.getMessages))

  private def handleHealth(exchange: HttpExchange): Unit =
    sendJson(exchange, 200, """{"status":"ok"}""")

  def start(): Unit = {
    server.start()
    logger.info(s"[${slaveNode.nodeId}] HTTP Server started on port ${server.getAddress.getPort}")
  }

  def stop(): Unit = {
    server.stop(0)
    // The request pool's threads are non-daemon; without this the JVM keeps running after stop
    pool.shutdownNow()
  }
}
