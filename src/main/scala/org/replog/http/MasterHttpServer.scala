package org.replog.http

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.replog.dto.AppendResponse
import org.replog.http.HttpSupport._
import org.replog.node.MasterNode
import upickle.default.write

import java.net.InetSocketAddress
import java.util.concurrent.{ExecutorService, Executors}
import java.util.logging.Logger

final class MasterHttpServer(port: Int, masterNode: MasterNode) {
  private val logger = Logger.getLogger(classOf[MasterHttpServer].getName)
  private val server = HttpServer.create(new InetSocketAddress(port), 0)
  private val pool: ExecutorService = Executors.newFixedThreadPool(10)

  server.createContext("/append", (exchange: HttpExchange) => route(exchange, "POST")(handleAppend))
  server.createContext("/list", (exchange: HttpExchange) => route(exchange, "GET")(handleList))
  server.createContext("/status", (exchange: HttpExchange) => route(exchange, "GET")(handleStatus))
  server.setExecutor(pool)

  private def handleAppend(exchange: HttpExchange): Unit = {
    val body = ujson.read(readBody(exchange)).obj
    val writeConcern = body.get("writeConcern").map(_.num.toInt).getOrElse(3)
    body.get("content") match {
      case Some(ujson.Str(content)) if writeConcern >= 1 && writeConcern <= masterNode.maxWriteConcern =>
        val response = masterNode.append(content, writeConcern)
        // 503 when the write concern was not reached; the body still carries the details
        val status = if (response.success) 200 else 503
        sendJson(exchange, status, AppendResponse.toJson(response))
        logger.info(s"Append request with content: '$content' processed")
      case _ => sendEmpty(exchange, 400)
    }
  }

  private def handleList(exchange: HttpExchange): Unit =
    sendJson(exchange, 200, write(masterNode.getMessages))

  private def handleStatus(exchange: HttpExchange): Unit =
    sendJson(exchange, 200, write(masterNode.replicaStatuses))

  def start(): Unit = {
    server.start()
    logger.info(s"Master HTTP Server started on port ${server.getAddress.getPort}")
  }

  def stop(): Unit = {
    server.stop(0)
    // The request pool's threads are non-daemon; without this the JVM keeps running after stop
    pool.shutdownNow()
  }
}
