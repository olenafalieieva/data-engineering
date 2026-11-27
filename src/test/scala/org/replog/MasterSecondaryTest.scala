package org.replog

import org.replog.dto.{AppendResponse, Message}
import org.replog.network.QueueNetworkStub
import org.replog.node.{MasterNode, ReplicationConfig, SecondaryNode}
import org.replog.store.MessagesStoreInMemory
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{ExecutorService, Executors}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}

class MasterSecondaryTest extends AnyFunSuite with BeforeAndAfterEach with Matchers {
  private var networkStub: QueueNetworkStub = _
  private var slave1: SecondaryNode = _
  private var slave2: SecondaryNode = _
  private var executor: ExecutorService = _
  private var masterNode: MasterNode = _

  override def beforeEach(): Unit = {
    networkStub = new QueueNetworkStub("slave1", "slave2")
    slave1 = new SecondaryNode("slave1", new MessagesStoreInMemory)
    slave2 = new SecondaryNode("slave2", new MessagesStoreInMemory)
    executor = Executors.newFixedThreadPool(8)
    startListener(slave1)
    startListener(slave2)
  }

  override def afterEach(): Unit = {
    if (masterNode != null) masterNode.close()
    masterNode = null
    executor.shutdownNow()
  }

  // Each secondary applies deliveries from its queue on its own thread, like the HTTP handler would
  private def startListener(slave: SecondaryNode): Unit = executor.execute(() => {
    try {
      while (true) {
        val delivery = networkStub.receive(slave.nodeId)
        // Only acknowledge what the secondary accepted, as the HTTP handler does
        if (slave.append(delivery.message)) delivery.acknowledge()
      }
    } catch {
      case _: InterruptedException => // test finished
    }
  })

  private def newMaster(config: ReplicationConfig = ReplicationConfig()): MasterNode = {
    masterNode = new MasterNode(new MessagesStoreInMemory, networkStub, List("slave1", "slave2"), config)
    masterNode
  }

  private def status(slaveId: String): String = masterNode.replicaStatuses(slaveId)

  private def timeMs(block: => Any): Long = {
    val start = System.nanoTime()
    block
    (System.nanoTime() - start) / 1000000
  }

  // Polls until the condition holds; fails if it does not hold within the timeout
  private def awaitTrue(condition: => Boolean, timeoutMs: Long = 5000L): Unit = {
    val deadline = System.currentTimeMillis() + timeoutMs
    while (!condition && System.currentTimeMillis() < deadline) Thread.sleep(20)
    assert(condition, s"condition not met within $timeoutMs ms")
  }

  // Eventual consistency: polls until the node lists exactly the expected contents
  private def awaitContents(nodeMessages: => List[Message], expected: String*): Unit = {
    awaitTrue(contents(nodeMessages) == expected.toList)
    contents(nodeMessages) shouldBe expected.toList
  }

  private def contents(messages: List[Message]): List[String] = messages.map(_.content)

  test("append with consistency level three is confirmed by the master and both secondaries") {
    val response = newMaster().append("Test message", 3)

    response.success shouldBe true
    response.confirmations shouldBe 3
  }

  test("messages are replicated to all secondaries without delay") {
    val response = newMaster().append("Important message", 3)

    response.success shouldBe true
    masterNode.getMessages should have size 1
    slave1.getMessages should have size 1
    slave2.getMessages should have size 1
    val msg = masterNode.getMessages.head
    msg.content shouldBe "Important message"
    slave1.getMessages.head.id shouldBe msg.id
    slave2.getMessages.head.id shouldBe msg.id
  }

  test("list returns messages in append order on the master and both secondaries") {
    newMaster()
    masterNode.append("Message 1", 3)
    masterNode.append("Message 2", 3)
    masterNode.append("Message 3", 3)

    val expected = List("Message 1", "Message 2", "Message 3")
    contents(masterNode.getMessages) shouldBe expected
    contents(slave1.getMessages) shouldBe expected
    contents(slave2.getMessages) shouldBe expected
  }

  test("append blocks for a delayed secondary while the other messages stay fast") {
    newMaster()
    slave2.delayMs = 1000

    val duration1 = timeMs(masterNode.append("Message 1", 3))
    duration1 should (be >= 900L and be < 1500L)
    slave2.getMessages should have size 1

    val duration2 = timeMs(masterNode.append("Message 2", 3))
    duration2 should (be >= 900L and be < 1500L)
    contents(slave2.getMessages) shouldBe List("Message 1", "Message 2")

    slave2.delayMs = 0L
    val duration3 = timeMs(masterNode.append("Message 3", 3))
    duration3 should be < 500L
    contents(slave2.getMessages) shouldBe List("Message 1", "Message 2", "Message 3")
  }

  test("append waits for the slowest secondary to acknowledge") {
    newMaster()
    slave1.delayMs = 1500
    slave2.delayMs = 2500

    val duration = timeMs(masterNode.append("Blocking test message", 3))

    duration should (be >= 2400L and be < 3000L)
    masterNode.getMessages should have size 1
    slave1.getMessages should have size 1
    slave2.getMessages should have size 1
  }

  test("append with variable secondary delays keeps the message order everywhere") {
    newMaster()
    slave1.delayMs = 800
    slave2.delayMs = 800
    val duration1 = timeMs(masterNode.append("Message 1", 3))
    duration1 should (be >= 750L and be < 1200L)

    slave1.delayMs = 600
    slave2.delayMs = 1200
    val duration2 = timeMs(masterNode.append("Message 2", 3))
    duration2 should (be >= 1100L and be < 1600L)

    slave1.delayMs = 0
    slave2.delayMs = 0
    val duration3 = timeMs(masterNode.append("Message 3", 3))
    duration3 should be < 500L

    val expected = List("Message 1", "Message 2", "Message 3")
    contents(masterNode.getMessages) shouldBe expected
    contents(slave1.getMessages) shouldBe expected
    contents(slave2.getMessages) shouldBe expected
  }

  test("write concern below the required acknowledgements does not wait for a delayed secondary") {
    newMaster()
    slave2.delayMs = 1000

    masterNode.append("Msg1", 1).success shouldBe true

    var msg2: Option[AppendResponse] = None
    val duration2 = timeMs { msg2 = Some(masterNode.append("Msg2", 2)) }
    msg2.map(_.success) shouldBe Some(true)
    duration2 should be < 500L

    val msg3 = Future(masterNode.append("Msg3", 3))
    Thread.sleep(200)
    msg3.isCompleted shouldBe false

    var msg4: Option[AppendResponse] = None
    val duration4 = timeMs { msg4 = Some(masterNode.append("Msg4", 1)) }
    msg4.map(_.success) shouldBe Some(true)
    duration4 should be < 500L
    msg3.isCompleted shouldBe false

    val slave2Now = contents(slave2.getMessages)
    slave2Now.length should be <= 2
    List("Msg1", "Msg2", "Msg3").take(slave2Now.length) shouldBe slave2Now

    Await.result(msg3, 5.seconds).success shouldBe true
    awaitContents(slave2.getMessages, "Msg1", "Msg2", "Msg3")
    awaitContents(masterNode.getMessages, "Msg1", "Msg2", "Msg3", "Msg4")
    awaitContents(slave1.getMessages, "Msg1", "Msg2", "Msg3", "Msg4")
  }

  test("secondary applies reordered deliveries in sequence order") {
    networkStub.reorderMessages("slave1", 2)
    newMaster()

    masterNode.append("m1", 1)
    masterNode.append("m2", 1)

    awaitContents(slave1.getMessages, "m1", "m2")
    contents(masterNode.getMessages) shouldBe List("m1", "m2")
  }

  test("secondary holds out-of-order messages and ignores duplicates") {
    val node = new SecondaryNode("solo", new MessagesStoreInMemory)

    node.append(Message(2, 2L, "second", 1))
    node.getMessages shouldBe empty

    node.append(Message(1, 1L, "first", 1))
    contents(node.getMessages) shouldBe List("first", "second")

    node.append(Message(1, 1L, "first", 1))
    contents(node.getMessages) shouldBe List("first", "second")
  }


  test("unreachable secondary becomes Unhealthy, and retries stop while it stays Unhealthy") {
    newMaster(ReplicationConfig(heartbeatIntervalMs = 50L, unhealthyAfterFailures = 3))
    networkStub.setUnavailable("slave2", true)

    masterNode.append("m1", 1).success shouldBe true
    awaitTrue(status("slave2") == "Unhealthy")

    // Unhealthy secondaries are not contacted for new messages, so a write concern of 3 fails at once
    val attemptsBefore = networkStub.appendAttempts("slave2")
    var m2: Option[AppendResponse] = None
    val duration = timeMs { m2 = Some(masterNode.append("m2", 3)) }
    m2.map(_.success) shouldBe Some(false)
    duration should be < 500L
    networkStub.appendAttempts("slave2") shouldBe attemptsBefore

    // Heartbeats keep running, but no retries are sent while the secondary is Unhealthy
    Thread.sleep(100)
    val attemptsUnhealthy = networkStub.appendAttempts("slave2")
    Thread.sleep(300)
    networkStub.appendAttempts("slave2") shouldBe attemptsUnhealthy
  }

  test("suspected secondary is retried about every two heartbeat intervals") {
    newMaster(ReplicationConfig(heartbeatIntervalMs = 100L, unhealthyAfterFailures = 1000))
    networkStub.setUnavailable("slave2", true)
    masterNode.append("m1", 1).success shouldBe true
    awaitTrue(status("slave2") == "Suspected")

    val attemptsBefore = networkStub.appendAttempts("slave2")
    Thread.sleep(1000)
    val retries = networkStub.appendAttempts("slave2") - attemptsBefore

    // About ten ticks pass in a second; every second tick is a retry, so about five attempts
    retries should (be >= 3 and be <= 7)
  }

  test("recovered secondary gets the messages it missed, in order, and becomes Healthy") {
    newMaster(ReplicationConfig(heartbeatIntervalMs = 50L))
    networkStub.setUnavailable("slave1", true)

    masterNode.append("m1", 1).success shouldBe true
    masterNode.append("m2", 1).success shouldBe true
    slave1.getMessages shouldBe empty

    networkStub.setUnavailable("slave1", false)

    awaitContents(slave1.getMessages, "m1", "m2")
    awaitTrue(status("slave1") == "Healthy")
  }

  test("write concern three fails fast while a secondary is down, and the message still reaches it after recovery") {
    newMaster(ReplicationConfig(heartbeatIntervalMs = 50L))
    networkStub.setUnavailable("slave2", true)

    val response = masterNode.append("m1", 3)

    response.success shouldBe false
    response.error shouldBe Some("Not enough confirmations. Got 2, required 3")
    contents(masterNode.getMessages) shouldBe List("m1")

    networkStub.setUnavailable("slave2", false)

    awaitContents(slave2.getMessages, "m1")
    Thread.sleep(200)
    // Only one copy, even though the message was retried
    contents(slave2.getMessages) shouldBe List("m1")
  }

  test("retry of a message the secondary already stored does not store it twice") {
    newMaster(ReplicationConfig(heartbeatIntervalMs = 50L))
    networkStub.setUnavailable("slave2", true)
    masterNode.append("m1", 1).success shouldBe true

    // Simulates an earlier retry that was stored but whose ACK was lost
    slave2.append(masterNode.getMessages.head)

    networkStub.setUnavailable("slave2", false)
    awaitTrue(status("slave2") == "Healthy")
    Thread.sleep(200)

    contents(slave2.getMessages) shouldBe List("m1")
  }

  test("message lost on the link is re-sent by retry, and write concern one does not block") {
    newMaster(ReplicationConfig(heartbeatIntervalMs = 100L))
    networkStub.dropMessage("slave1")

    var response: Option[AppendResponse] = None
    val duration = timeMs { response = Some(masterNode.append("m1", 1)) }
    response.map(_.success) shouldBe Some(true)
    duration should be < 500L

    // Lost deliveries are retried about every 200 ms, so several attempts reach the link
    Thread.sleep(1000)
    networkStub.appendAttempts("slave1") should be >= 3
    slave1.getMessages shouldBe empty

    networkStub.removeDrop("slave1")
    awaitContents(slave1.getMessages, "m1")
  }

  test("retries sent while a link is delayed are stored once") {
    newMaster(ReplicationConfig(heartbeatIntervalMs = 100L))
    masterNode.append("m1", 1).success shouldBe true
    awaitContents(slave2.getMessages, "m1")

    networkStub.setDelay("slave2", 1500L)
    val attemptsBefore = networkStub.appendAttempts("slave2")
    masterNode.append("m2", 1).success shouldBe true

    // The delayed copy takes 1.5 s to arrive, so several retries are sent before it does
    Thread.sleep(1000)
    networkStub.appendAttempts("slave2") - attemptsBefore should be >= 3

    networkStub.removeDelay("slave2")
    awaitContents(slave2.getMessages, "m1", "m2")
    // Give the late retry copies time to arrive; they must be dropped as duplicates
    Thread.sleep(1500)
    contents(slave2.getMessages) shouldBe List("m1", "m2")
  }

  test("a message lost for one secondary holds back later messages there until the retry gets through") {
    newMaster(ReplicationConfig())
    masterNode.append("m1", 1).success shouldBe true
    masterNode.append("m2", 1).success shouldBe true
    awaitContents(slave1.getMessages, "m1", "m2")

    networkStub.dropMessage("slave1")
    masterNode.append("m3", 1).success shouldBe true
    networkStub.removeDrop("slave1")
    masterNode.append("m4", 1).success shouldBe true

    // m3 was lost, so m4 waits on the secondary. The retry for m3 is due two heartbeat intervals after it was sent
    contents(slave1.getMessages) shouldBe List("m1", "m2")

    Thread.sleep(3500)
    contents(slave1.getMessages) shouldBe List("m1", "m2", "m3", "m4")
    contents(masterNode.getMessages) shouldBe List("m1", "m2", "m3", "m4")
  }
}
