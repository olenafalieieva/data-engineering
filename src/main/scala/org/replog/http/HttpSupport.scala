package org.replog.http

import com.sun.net.httpserver.HttpExchange

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.logging.{Level, Logger}

private[http] object HttpSupport {
  private val logger = Logger.getLogger(getClass.getName)

  // Runs the handler for the expected method; other methods get 405, unexpected failures get 500
  def route(exchange: HttpExchange, method: String)(handler: HttpExchange => Unit): Unit =
    try {
      if (exchange.getRequestMethod == method) handler(exchange)
      else sendEmpty(exchange, 405)
    } catch {
      case e: Exception =>
        logger.log(Level.SEVERE, s"Request ${exchange.getRequestURI} failed", e)
        sendEmpty(exchange, 500)
    }

  def readBody(exchange: HttpExchange): String =
    new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)

  def sendJson(exchange: HttpExchange, status: Int, json: String): Unit = {
    val bytes = json.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.set("Content-Type", "application/json; charset=utf-8")
    // Content-Length must be the byte count, not the character count
    exchange.sendResponseHeaders(status, bytes.length)
    try {
      exchange.getResponseBody.write(bytes)
    } catch {
      case e: IOException => logger.warning(s"Client disconnected while writing response: ${e.getMessage}")
    } finally {
      exchange.close()
    }
  }

  def sendEmpty(exchange: HttpExchange, status: Int): Unit =
    try {
      exchange.sendResponseHeaders(status, -1)
    } catch {
      case e: IOException => logger.warning(s"Client disconnected before response could be sent: ${e.getMessage}")
    } finally {
      exchange.close()
    }
}
