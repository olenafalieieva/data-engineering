package org.replog

import org.replog.http.SecondaryHttpServer
import org.replog.node.SecondaryNode
import org.replog.store.{MessagesStore, MessagesStoreInMemory}

import java.util.Scanner
import java.util.concurrent.CountDownLatch
import scala.annotation.tailrec

object SecondaryApplication {

  def main(args: Array[String]): Unit = {
    var nodeId = "slave1"
    var port = 8081
    var storeType = "random"
    var delayMs = 0L

    args.sliding(2, 2).foreach {
      case Array("--id", value) => nodeId = value
      case Array("--port", value) => port = value.toInt
      case Array("--store", value) => storeType = value
      case Array("--delay", value) => delayMs = value.toLong
      case _ =>
    }

    val store: MessagesStore = new MessagesStoreInMemory
    val slaveNode = new SecondaryNode(nodeId, store, delayMs)
    val httpServer = new SecondaryHttpServer(port, slaveNode)
    httpServer.start()

    println("\n╔════════════════════════════════════════╗")
    println("║     Secondary Node Started                   ║")
    println("╠════════════════════════════════════════╣")
    println(s"║ ID: $nodeId")
    println(s"║ Port: $port")
    println(s"║ Store Type: $storeType")
    println(s"║ Delay (ms): $delayMs")
    println("╚════════════════════════════════════════╝\n")

    interactiveMode(slaveNode)

    httpServer.stop()
  }

  private def interactiveMode(slaveNode: SecondaryNode): Unit = {
    val scanner = new Scanner(System.in)
    println("Commands: list, exit")

    @tailrec
    def loop(): Unit = {
      print(s"[${slaveNode.nodeId}]> ")
      // No terminal attached (e.g. docker run without -i): keep serving HTTP instead of exiting
      if (!scanner.hasNextLine) new CountDownLatch(1).await()
      val input = scanner.nextLine().trim

      if (!input.equalsIgnoreCase("exit")) {
        if (input.equalsIgnoreCase("list")) {
          val messages = slaveNode.getMessages
          println(s"Messages (${messages.size}):")
          messages.foreach(msg => println(s"  [${msg.id}] ${msg.content}"))
        } else if (input.nonEmpty) {
          println("Unknown command")
        }
        loop()
      }
    }

    loop()
    scanner.close()
  }
}
