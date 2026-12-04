package dev.kourier.amqp.channel

import dev.kourier.amqp.AMQPException
import dev.kourier.amqp.connection.AMQPConfig
import dev.kourier.amqp.connection.DefaultAMQPConnection
import dev.kourier.amqp.connection.amqpConfig
import kotlinx.coroutines.*
import kotlinx.coroutines.test.runTest
import kotlin.test.*
import kotlin.time.Duration.Companion.milliseconds

/**
 * A close whose answer never comes, then a second close. The channel runs on a connection that is never connected:
 * the frames written to it go nowhere, and are counted.
 */
class ChannelCloseRetryTest {

    private class CountingConnection(config: AMQPConfig, scope: CoroutineScope) : DefaultAMQPConnection(config, scope) {
        var writes = 0
            private set

        override suspend fun write(bytes: ByteArray) {
            writes++
            super.write(bytes)
        }
    }

    @Test
    fun closeRetriedAfterAFailedCloseSendsNothing() = runTest {
        withContext(Dispatchers.Default) {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            try {
                val connection = CountingConnection(amqpConfig { server { rpcTimeout = 200.milliseconds } }, scope)
                val channel = DefaultAMQPChannel(connection, id = 1u, frameMax = 4096u)

                // The close is written, its answer never comes.
                assertFailsWith<AMQPException.RpcTimeout> { channel.close() }
                assertEquals(1, connection.writes)

                // The broker has the first close: a second one would reach it after it forgets the channel.
                channel.close()
                assertEquals(1, connection.writes, "the close was sent again")
                assertTrue(channel.channelClosed.isCompleted)
                assertTrue(channel.channelClosed.await().isInitiatedByApplication)
                assertFailsWith<AMQPException.ChannelClosed> { channel.basicAck(1u, multiple = false) }
                assertEquals(1, connection.writes)
            } finally {
                scope.cancel()
            }
        }
    }

}
