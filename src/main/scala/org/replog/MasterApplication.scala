package org.replog

import org.replog.http.MasterHttpServer
import org.replog.network.{HttpNetworkClient, NetworkClient}
import org.replog.node.{MasterNode, ReplicationConfig}
import org.replog.store.{MessagesStore, MessagesStoreInMemory}

import java.util.Scanner
import java.util.concurrent.CountDownLatch
import scala.annotation.tailrec
import scala.collection.immutable.ListMap

object MasterApplication {
  private val AppendPattern = """(.+?)\s+(\d+)""".r

  def main(args: Array[String]): Unit = {
    var port = 8080
    var networkType = "http"
    var storeType = "random"
    var heartbeatMs = 1000L
    var slaveEndpoints: Map[String, String] = Map.empty

    args.sliding(2, 2).foreach {
      case Array("--port", value) => port = value.toInt
      case Array("--network", value) => networkType = value
      case Array("--store", value) => storeType = value
      case Array("--slave-endpoints", value) => slaveEndpoints = parseEndpoints(value)
      case Array("--heartbeat-ms", value) => heartbeatMs = value.toLong
      case _ =>
    }

    val slaveNodeIds = if (slaveEndpoints.nonEmpty) slaveEndpoints.keys.toList else List("slave1", "slave2")
    val store: MessagesStore = new MessagesStoreInMemory
    val config = ReplicationConfig(heartbeatIntervalMs = heartbeatMs)
    val networkClient = createNetworkClient(networkType, slaveEndpoints, config)
    val masterNode = new MasterNode(store, networkClient, slaveNodeIds, config)
    val httpServer = new MasterHttpServer(port, masterNode)
    httpServer.start()

    println("\n╔════════════════════════════════════════╗")
    println("║     Master Node Started                  ║")
    println("╠════════════════════════════════════════╣")
    println(s"║ Port: $port")
    println(s"║ Network Type: $networkType")
    println(s"║ Store Type: $storeType")
    println("║ Default Write Concern: 3")
    println(s"║ Heartbeat (ms): $heartbeatMs")
    println(s"║ Slaves: ${slaveNodeIds.mkString(", ")}")
    println("╚════════════════════════════════════════╝\n")

    interactiveMode(masterNode)

    masterNode.close()
    httpServer.stop()
  }

  private def createNetworkClient(networkType: String, slaveEndpoints: Map[String, String], config: ReplicationConfig): NetworkClient = {
    // The in-memory queue stub has no secondaries attached in this app, so only HTTP is supported here
    if (!networkType.equalsIgnoreCase("http")) {
      throw new IllegalArgumentException(s"Unsupported network type: $networkType (only 'http' is supported)")
    }
    val endpoints = if (slaveEndpoints.nonEmpty) slaveEndpoints else defaultEndpoints
    new HttpNetworkClient(endpoints, config.heartbeatIntervalMs, config.requestTimeoutMs)
  }

  private val defaultEndpoints: Map[String, String] =
    Map("slave1" -> "http://localhost:8081", "slave2" -> "http://localhost:8082")

  // ListMap keeps the order given on the command line, which is the order the secondaries are contacted in
  private def parseEndpoints(arg: String): Map[String, String] =
    ListMap.from(arg.split(",").toList.flatMap { pair =>
      pair.split("=", 2) match {
        case Array(id, url) => Some(id.trim -> url.trim)
        case _ => None
      }
    })

  private def interactiveMode(masterNode: MasterNode): Unit = {
    val scanner = new Scanner(System.in)
    println("Commands:")
    println("  append <msg>              - Append message (default writeConcern=3)")
    println(s"  append <msg> <concern>    - Append with specific write concern (1-${masterNode.maxWriteConcern})")
    println("  list                      - Show all messages")
    println("  status                    - Show health of each secondary")
    println("  exit                      - Exit\n")

    @tailrec
    def loop(): Unit = {
      print("> ")
      // No terminal attached (e.g. docker run without -i): keep serving HTTP instead of exiting
      if (!scanner.hasNextLine) new CountDownLatch(1).await()
      val input = scanner.nextLine().trim

      if (!input.equalsIgnoreCase("exit")) {
        if (input.nonEmpty) handleCommand(input, masterNode)
        loop()
      }
    }

    loop()
    scanner.close()
  }

  private def handleCommand(input: String, masterNode: MasterNode): Unit =
    if (input.startsWith("append ")) {
      val rest = input.substring(7).trim
      val (content, writeConcern) = rest match {
        case AppendPattern(text, concern) => (text, concern.toInt)
        case _ => (rest, 3)
      }
      if (writeConcern < 1 || writeConcern > masterNode.maxWriteConcern) {
        println(s"Write concern must be 1-${masterNode.maxWriteConcern}")
      } else {
        val response = masterNode.append(content, writeConcern)
        if (response.success) {
          println(s"Message appended. ID: ${response.messageId.getOrElse("")}, " +
            s"Write Concern: $writeConcern, Confirmations: ${response.confirmations}")
        } else {
          println(s"✗ Failed: ${response.error.getOrElse("")}")
        }
      }
    } else if (input.equalsIgnoreCase("list")) {
      val messages = masterNode.getMessages
      println(s"Messages (${messages.size}):")
      messages.foreach(msg => println(s"  [${msg.id}] ${msg.content}"))
    } else if (input.equalsIgnoreCase("status")) {
      masterNode.replicaStatuses.toList.sortBy(_._1).foreach { case (id, status) => println(s"  $id: $status") }
    } else {
      println("Unknown command. Type 'append <msg>', 'list', 'status', or 'exit'")
    }
}
