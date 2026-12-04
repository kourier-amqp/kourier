package dev.kourier.amqp.robust

import dev.kourier.amqp.Frame
import dev.kourier.amqp.channel.AMQPChannel
import dev.kourier.amqp.connection.AMQPConfig
import dev.kourier.amqp.connection.ConnectionState
import dev.kourier.amqp.connection.amqpConfig
import io.ktor.utils.io.core.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runTest
import kotlin.concurrent.Volatile
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.uuid.Uuid

/**
 * Runs [beforeNextStartOk] once, on the next handshake, between the broker's `connection.start` and the start-ok
 * answering it: the broker accepts nothing but the handshake then.
 */
private class HandshakeHookConnection(
    config: AMQPConfig,
    scope: CoroutineScope,
) : RobustAMQPConnection(config, scope) {

    @Volatile
    var beforeNextStartOk: (suspend HandshakeHookConnection.() -> Unit)? = null
    val hookRan = CompletableDeferred<Unit>()

    override suspend fun write(vararg frames: Frame) {
        if (frames.any { it.payload is Frame.Method.Connection.StartOk }) {
            beforeNextStartOk?.let { hook ->
                beforeNextStartOk = null
                hook()
                hookRan.complete(Unit)
            }
        }
        super.write(*frames)
    }

    /** Writes [frame] on the socket as is, like a frame already on its way when the handshake starts. */
    suspend fun writeAsIs(frame: Frame) = super.write(frame)

    public override suspend fun connect() = super.connect()
}

class ReconnectHandshakeTest {

    private val config = amqpConfig {
        server {
            timeout = 3.seconds
            rpcTimeout = 5.seconds
            reconnectInitialDelay = 200.milliseconds
            reconnectMaxDelay = 1.seconds
        }
    }

    private suspend fun withHandshakeHookConnection(
        block: suspend CoroutineScope.(HandshakeHookConnection) -> Unit,
    ) = withContext(Dispatchers.Default) {
        val scope = CoroutineScope(coroutineContext + SupervisorJob())
        val connection = HandshakeHookConnection(config, scope)
        try {
            connection.connect()
            block(connection)
        } finally {
            runCatching { withTimeout(5.seconds) { connection.close() } }
            scope.cancel()
        }
    }

    /** Makes the broker close the connection: a heartbeat is only allowed on channel 0. */
    private suspend fun dropConnection(connection: HandshakeHookConnection) {
        connection.write(Frame(channelId = 1u, payload = Frame.Heartbeat))
    }

    private suspend fun assertWorks(channel: AMQPChannel) {
        val queue = "test-reconnect-handshake-${Uuid.random()}"
        channel.queueDeclare(queue, durable = false, exclusive = false, autoDelete = false, arguments = emptyMap())
        try {
            channel.basicPublish("after reconnect".toByteArray(), "", queue)
            val message = withTimeout(5.seconds) {
                var get = channel.basicGet(queue, noAck = true)
                while (get.message == null) {
                    delay(50.milliseconds)
                    get = channel.basicGet(queue, noAck = true)
                }
                get.message
            }
            assertEquals("after reconnect", assertNotNull(message).body.decodeToString())
        } finally {
            channel.queueDelete(queue)
        }
    }

    /**
     * The broker aborts a handshake that receives anything else than the handshake (`handshake_error`,
     * `unexpected_frame`), and closes the socket. The connection must try again, and reconnect.
     */
    @Test
    fun reconnectRetriesAfterAHandshakeError() = runTest {
        withHandshakeHookConnection { connection ->
            val channel = connection.openChannel()
            connection.beforeNextStartOk = {
                writeAsIs(Frame(channelId = 1u, payload = Frame.Method.Channel.Open(reserved1 = "")))
            }
            val reopened = async(start = CoroutineStart.UNDISPATCHED) { connection.openedResponses.first() }

            dropConnection(connection)
            withTimeout(5.seconds) { connection.hookRan.await() }

            withTimeout(20.seconds) { reopened.await() }
            // connection.open-ok is published before connect() marks the connection open.
            withTimeout(5.seconds) { while (connection.state != ConnectionState.OPEN) delay(10.milliseconds) }
            assertWorks(channel)
            assertWorks(connection.openChannel())
        }
    }

    /**
     * A channel opened while the connection reconnects must not send its `channel.open` during the handshake, which
     * would make the broker abort it: the channel opens once the connection is open again.
     */
    @Test
    fun openChannelDuringAReconnectDoesNotStopTheReconnect() = runTest {
        withHandshakeHookConnection { connection ->
            val channel = connection.openChannel()
            val handshakeHeld = CompletableDeferred<Unit>()
            connection.beforeNextStartOk = {
                handshakeHeld.complete(Unit)
                // The application opens a channel while the handshake is in progress.
                delay(1.seconds)
            }
            val reopened = async(start = CoroutineStart.UNDISPATCHED) { connection.openedResponses.first() }

            dropConnection(connection)
            withTimeout(5.seconds) { handshakeHeld.await() }
            val opened = async { connection.openChannel() }

            withTimeout(20.seconds) { reopened.await() }
            val newChannel = withTimeout(20.seconds) { opened.await() }
            assertEquals(ConnectionState.OPEN, connection.state)
            assertWorks(newChannel)
            assertWorks(channel)
        }
    }

    /** A channel opened while the connection reconnects waits for it, and fails if the application closes it. */
    @Test
    fun openChannelDuringAReconnectFailsWhenTheConnectionIsClosed() = runTest {
        withHandshakeHookConnection { connection ->
            val release = CompletableDeferred<Unit>()
            connection.beforeNextStartOk = { release.await() }

            dropConnection(connection)
            withTimeout(5.seconds) { while (connection.state == ConnectionState.OPEN) delay(10.milliseconds) }
            val opened = async { runCatching { connection.openChannel() } }

            withTimeout(5.seconds) { connection.close() }
            release.complete(Unit)
            val result = withTimeout(5.seconds) { opened.await() }
            assertEquals(true, result.isFailure, "openChannel() succeeded on a closed connection")
        }
    }

}
