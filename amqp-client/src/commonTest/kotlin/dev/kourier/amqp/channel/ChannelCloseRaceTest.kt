package dev.kourier.amqp.channel

import dev.kourier.amqp.AMQPException
import dev.kourier.amqp.AMQPResponse
import dev.kourier.amqp.ChannelId
import dev.kourier.amqp.connection.AMQPConfig
import dev.kourier.amqp.connection.ConnectionState
import dev.kourier.amqp.connection.DefaultAMQPConnection
import dev.kourier.amqp.connection.amqpConfig
import io.ktor.utils.io.core.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runTest
import kotlin.test.*
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.uuid.Uuid

/**
 * A frame sent on a channel the broker has already closed makes the broker close the whole connection
 * (CHANNEL_ERROR 504 "expected 'channel.open'"), and every other channel with it. These tests send an ack or a nack
 * while the channel closes, and check that the other channels of the connection keep working.
 */
class ChannelCloseRaceTest {

    /**
     * Cleans up late after its close, as when the dispatcher is busy: a coroutine of the application that acks or nacks
     * a delivery runs after the broker has closed the channel, before the clean-up marks it closed.
     */
    private class LateCleanUpChannel(
        connection: DefaultAMQPConnection,
        id: ChannelId,
        frameMax: UInt,
    ) : DefaultAMQPChannel(connection, id, frameMax) {
        override suspend fun cancelAll(channelClosed: AMQPException.ChannelClosed) {
            delay(500.milliseconds)
            super.cancelAll(channelClosed)
        }
    }

    private class LateCleanUpConnection(
        config: AMQPConfig,
        scope: CoroutineScope,
    ) : DefaultAMQPConnection(config, scope) {
        override fun createChannel(id: ChannelId, frameMax: UInt): AMQPChannel = LateCleanUpChannel(this, id, frameMax)

        public override suspend fun connect() = super.connect()
    }

    private suspend fun withLateCleanUpConnection(
        block: suspend CoroutineScope.(DefaultAMQPConnection) -> Unit,
    ) = withContext(Dispatchers.Default) {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val connection = LateCleanUpConnection(amqpConfig {}, scope)
        try {
            connection.connect()
            block(connection)
        } finally {
            runCatching { connection.close() }
            scope.cancel()
        }
    }

    /** A queue of its own, consumed on its own channel, to check that the connection still delivers. */
    private class Witness(val channel: AMQPChannel, val queue: String, val deliveries: AMQPReceiveChannel)

    private suspend fun witness(connection: DefaultAMQPConnection): Witness {
        val channel = connection.openChannel()
        val queue = "test-close-race-witness-${Uuid.random()}"
        channel.queueDeclare(queue, durable = false, exclusive = false, autoDelete = true, arguments = emptyMap())
        return Witness(channel, queue, channel.basicConsume(queue, noAck = true))
    }

    private suspend fun assertStillDelivers(connection: DefaultAMQPConnection, witness: Witness) {
        // Let the broker handle what was sent before checking.
        delay(200.milliseconds)
        assertEquals(ConnectionState.OPEN, connection.state, "the connection was closed")
        assertFalse(connection.connectionClosed.isCompleted, "the connection was closed")
        witness.channel.basicPublish("still open".toByteArray(), "", witness.queue)
        val delivery = withTimeout(5.seconds) { witness.deliveries.receive() }
        assertEquals("still open", delivery.message.body.decodeToString())
    }

    /** Opens a channel and returns it with a delivery it has not acked yet. */
    private suspend fun channelWithUnackedDelivery(
        connection: DefaultAMQPConnection,
    ): Pair<AMQPChannel, AMQPResponse.Channel.Message.Delivery> {
        val channel = connection.openChannel()
        val queue = "test-close-race-${Uuid.random()}"
        channel.queueDeclare(queue, durable = false, exclusive = false, autoDelete = true, arguments = emptyMap())
        val deliveries = channel.basicConsume(queue, noAck = false)
        channel.basicPublish("to nack".toByteArray(), "", queue)
        return channel to withTimeout(5.seconds) { deliveries.receive() }
    }

    @Test
    fun nackWhileTheApplicationClosesTheChannelKeepsTheConnectionOpen() = runTest {
        withLateCleanUpConnection { connection ->
            val witness = witness(connection)
            val (channel, delivery) = channelWithUnackedDelivery(connection)

            val closeOk = async(start = CoroutineStart.UNDISPATCHED) { channel.closedResponses.first() }
            val close = launch { channel.close() }
            closeOk.await() // The broker has closed the channel, close() has not returned yet.

            val nack = runCatching { channel.basicNack(delivery.message.deliveryTag, multiple = false, requeue = true) }
            close.join()

            assertStillDelivers(connection, witness)
            assertIs<AMQPException.ChannelClosed>(nack.exceptionOrNull(), "the nack was sent on the closed channel")
        }
    }

    @Test
    fun ackWhileTheApplicationClosesTheChannelKeepsTheConnectionOpen() = runTest {
        withLateCleanUpConnection { connection ->
            val witness = witness(connection)
            val (channel, delivery) = channelWithUnackedDelivery(connection)

            val closeOk = async(start = CoroutineStart.UNDISPATCHED) { channel.closedResponses.first() }
            val close = launch { channel.close() }
            closeOk.await()

            val ack = runCatching { channel.basicAck(delivery.message.deliveryTag, multiple = false) }
            close.join()

            assertStillDelivers(connection, witness)
            assertIs<AMQPException.ChannelClosed>(ack.exceptionOrNull(), "the ack was sent on the closed channel")
        }
    }

    @Test
    fun nackAfterTheBrokerClosesTheChannelKeepsTheConnectionOpen() = runTest {
        withLateCleanUpConnection { connection ->
            val witness = witness(connection)
            val (channel, delivery) = channelWithUnackedDelivery(connection)

            // The broker closes the channel: 404 NOT_FOUND on a queue that does not exist.
            val closed = async(start = CoroutineStart.UNDISPATCHED) { channel.closedResponses.first() }
            val refused = async { runCatching { channel.queueDeclarePassive("test-close-race-missing-${Uuid.random()}") } }
            assertEquals(404u, closed.await().replyCode?.toUInt())

            val nack = runCatching { channel.basicNack(delivery.message.deliveryTag, multiple = false, requeue = true) }
            assertIs<AMQPException.ChannelClosed>(refused.await().exceptionOrNull())

            assertStillDelivers(connection, witness)
            val refusal = assertIs<AMQPException.ChannelClosed>(
                nack.exceptionOrNull(),
                "the nack was sent on the closed channel",
            )
            assertEquals(404u, refusal.replyCode?.toUInt())
        }
    }

    @Test
    fun concurrentClosesSendASingleClose() = runTest {
        withLateCleanUpConnection { connection ->
            val witness = witness(connection)
            val channel = connection.openChannel()

            val closes = List(2) { async { channel.close() } }
            withTimeout(10.seconds) { closes.awaitAll() }
            assertTrue(channel.channelClosed.isCompleted)

            assertStillDelivers(connection, witness)
        }
    }

    @Test
    fun closeFromTheCancellationOfAConsumerDoesNotHang() = runTest {
        withLateCleanUpConnection { connection ->
            val witness = witness(connection)
            val channel = connection.openChannel()
            val queue = "test-close-race-callback-${Uuid.random()}"
            channel.queueDeclare(queue, durable = false, exclusive = false, autoDelete = true, arguments = emptyMap())
            val canceled = CompletableDeferred<Unit>()
            channel.basicConsume(queue, noAck = true, onDelivery = {}, onCanceled = {
                channel.close()
                canceled.complete(Unit)
            })

            withTimeout(5.seconds) { channel.close() }
            withTimeout(5.seconds) { canceled.await() }

            assertStillDelivers(connection, witness)
        }
    }

    @Test
    fun closeOfAClosedChannelReturns() = runTest {
        withLateCleanUpConnection { connection ->
            val witness = witness(connection)
            val channel = connection.openChannel()

            channel.close()
            withTimeout(5.seconds) { channel.close() }
            assertEquals(ConnectionState.CLOSED, channel.state)

            assertStillDelivers(connection, witness)
        }
    }

}
