package dev.kourier.amqp.robust

import dev.kourier.amqp.AMQPException
import dev.kourier.amqp.AMQPResponse
import dev.kourier.amqp.ChannelId
import dev.kourier.amqp.channel.AMQPChannel
import dev.kourier.amqp.connection.AMQPConfig
import dev.kourier.amqp.connection.ConnectionState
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
 * Handles a close by the broker late, as when the dispatcher is busy: the application acts on the channel after the
 * broker has closed it, before the channel handles the close (and restores itself).
 */
private class LateBrokerCloseChannel(
    connection: RobustAMQPConnection,
    id: ChannelId,
    frameMax: UInt,
) : RobustAMQPChannel(connection, id, frameMax) {
    override suspend fun cancelAll(channelClosed: AMQPException.ChannelClosed) {
        if (!channelClosed.isInitiatedByApplication) delay(500.milliseconds)
        super.cancelAll(channelClosed)
    }
}

private class LateBrokerCloseConnection(
    config: AMQPConfig,
    scope: CoroutineScope,
) : RobustAMQPConnection(config, scope) {
    override fun createChannel(id: ChannelId, frameMax: UInt): AMQPChannel = LateBrokerCloseChannel(this, id, frameMax)

    public override suspend fun connect() = super.connect()
}

class BrokerChannelCloseWindowTest {

    private suspend fun withLateBrokerCloseConnection(
        block: suspend CoroutineScope.(LateBrokerCloseConnection) -> Unit,
    ) = withContext(Dispatchers.Default) {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val connection = LateBrokerCloseConnection(amqpConfig {}, scope)
        try {
            connection.connect()
            block(connection)
        } finally {
            runCatching { withTimeout(5.seconds) { connection.close() } }
            scope.cancel()
        }
    }

    private suspend fun assertConnectionWorks(connection: LateBrokerCloseConnection) {
        assertEquals(ConnectionState.OPEN, connection.state)
        val channel = connection.openChannel()
        val queue = "test-broker-close-window-witness-${Uuid.random()}"
        channel.queueDeclare(queue, durable = false, exclusive = false, autoDelete = false, arguments = emptyMap())
        channel.queueDelete(queue)
        channel.close()
    }

    /** Closes [channel] on the broker side (404 on a missing queue), and returns once the broker has closed it. */
    private suspend fun CoroutineScope.closeOnTheBroker(channel: AMQPChannel): Deferred<Result<*>> {
        val closed = async(start = CoroutineStart.UNDISPATCHED) { channel.closedResponses.first() }
        val refused = async { runCatching { channel.queueDeclarePassive("test-broker-close-window-missing-${Uuid.random()}") } }
        assertEquals(404u, closed.await().replyCode?.toUInt())
        return refused
    }

    /**
     * The application closes the channel right after the broker did: the close waits for the restore, then closes the
     * channel, which stays closed.
     */
    @Test
    fun closeRightAfterABrokerCloseIsNotUndoneByTheRestore() = runTest {
        withLateBrokerCloseConnection { connection ->
            val channel = connection.openChannel()
            val refused = closeOnTheBroker(channel)

            withTimeout(5.seconds) { channel.close() }
            assertIs<AMQPException.ChannelClosed>(refused.await().exceptionOrNull())

            // Leave the restore time to run, if it were to.
            delay(1.seconds)
            assertEquals(ConnectionState.CLOSED, channel.state)
            assertTrue(channel.channelClosed.await().isInitiatedByApplication)
            assertConnectionWorks(connection)
        }
    }

    /** The consumers of a channel the application closes right after the broker did are told, once restored, and stop. */
    @Test
    fun closeRightAfterABrokerCloseEndsTheConsumers() = runTest {
        withLateBrokerCloseConnection { connection ->
            val channel = connection.openChannel()
            val queue = "test-broker-close-window-consumer-${Uuid.random()}"
            channel.queueDeclare(queue, durable = false, exclusive = false, autoDelete = false, arguments = emptyMap())
            try {
                val deliveries = channel.basicConsume(queue, noAck = true)
                val canceled = CompletableDeferred<AMQPResponse.Channel>()
                channel.basicConsume(queue, noAck = true, onDelivery = {}, onCanceled = { canceled.complete(it) })

                closeOnTheBroker(channel)
                withTimeout(5.seconds) { channel.close() }

                assertTrue(withTimeout(5.seconds) { deliveries.receiveCatching() }.isClosed)
                assertIs<AMQPResponse.Channel.Closed>(withTimeout(5.seconds) { canceled.await() })
                assertConnectionWorks(connection)
            } finally {
                runCatching { withTimeout(5.seconds) { connection.openChannel().queueDelete(queue) } }
            }
        }
    }

    /** A consumer may close its channel from its cancellation, whether the channel closes right after a broker close or not. */
    @Test
    fun closeFromTheCancellationOfAConsumerDoesNotHang() = runTest {
        withLateBrokerCloseConnection { connection ->
            for (afterABrokerClose in listOf(false, true)) {
                val channel = connection.openChannel()
                val queue = "test-broker-close-window-callback-${Uuid.random()}"
                channel.queueDeclare(queue, durable = false, exclusive = false, autoDelete = false, arguments = emptyMap())
                try {
                    val canceled = CompletableDeferred<Unit>()
                    channel.basicConsume(queue, noAck = true, onDelivery = {}, onCanceled = {
                        channel.close()
                        canceled.complete(Unit)
                    })

                    if (afterABrokerClose) closeOnTheBroker(channel)
                    withTimeout(5.seconds) { channel.close() }
                    withTimeout(5.seconds) { canceled.await() }
                    assertEquals(ConnectionState.CLOSED, channel.state)
                } finally {
                    runCatching { withTimeout(5.seconds) { connection.openChannel().queueDelete(queue) } }
                }
            }
            assertConnectionWorks(connection)
        }
    }

    /** An ack right after the broker closed the channel is ignored, like an ack of a stale delivery tag. */
    @Test
    fun ackRightAfterABrokerCloseIsIgnored() = runTest {
        withLateBrokerCloseConnection { connection ->
            val channel = connection.openChannel()
            val queue = "test-broker-close-window-${Uuid.random()}"
            channel.queueDeclare(queue, durable = false, exclusive = false, autoDelete = false, arguments = emptyMap())
            try {
                val deliveries = channel.basicConsume(queue, noAck = false)
                channel.basicPublish("to ack".toByteArray(), "", queue)
                val delivery = withTimeout(5.seconds) { deliveries.receive() }

                closeOnTheBroker(channel)
                channel.basicAck(delivery.message.deliveryTag, multiple = false)
                channel.basicNack(delivery.message.deliveryTag, multiple = false, requeue = true)
                channel.basicReject(delivery.message.deliveryTag, requeue = true)

                assertConnectionWorks(connection)
            } finally {
                runCatching { withTimeout(5.seconds) { connection.openChannel().queueDelete(queue) } }
            }
        }
    }

}
