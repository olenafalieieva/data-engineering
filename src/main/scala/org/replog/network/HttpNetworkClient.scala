package org.replog.network

import org.replog.dto.Message
import upickle.default.write

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.FutureConverters._

final class HttpNetworkClient(slaveEndpoints: Map[String, String], heartbeatTimeoutMs: Long, requestTimeoutMs: Long)
    extends NetworkClient {
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic
  private val httpClient = HttpClient.newHttpClient()
  @volatile private var closed = false

  override def appendMessage(slaveNodeId: String, message: Message): Future[Unit] =
    withEndpoint(slaveNodeId) { endpoint =>
      send(HttpRequest.newBuilder()
        .uri(URI.create(s"$endpoint/append"))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(write(message)))
        .timeout(Duration.ofMillis(requestTimeoutMs))
        .build())
    }

  override def heartbeat(slaveNodeId: String): Future[Unit] =
    withEndpoint(slaveNodeId) { endpoint =>
      send(HttpRequest.newBuilder()
        .uri(URI.create(s"$endpoint/health"))
        .GET()
        .timeout(Duration.ofMillis(heartbeatTimeoutMs))
        .build())
    }

  override def close(): Unit = closed = true

  private def withEndpoint(slaveNodeId: String)(request: String => Future[Unit]): Future[Unit] =
    if (closed) {
      Future.failed(new IllegalStateException("Network client is closed"))
    } else {
      slaveEndpoints.get(slaveNodeId) match {
        case Some(endpoint) => request(endpoint)
        case None => Future.failed(new IllegalArgumentException(s"Unknown secondary node: $slaveNodeId"))
      }
    }

  private def send(request: HttpRequest): Future[Unit] =
    httpClient.sendAsync(request, HttpResponse.BodyHandlers.discarding()).asScala.map { response =>
      if (response.statusCode() < 200 || response.statusCode() >= 300) {
        throw new RuntimeException(s"HTTP error: ${response.statusCode()}")
      }
    }
}
