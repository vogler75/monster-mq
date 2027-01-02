package at.rocworks

import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.locks.LockSupport
import kotlin.concurrent.thread

/** Forwards connections to a local port, and can interrupt, stop or slow them down. */
class TcpLink(private val targetPort: Int, private val bytesPerSecond: Long = Long.MAX_VALUE) : AutoCloseable {
    private val server = ServerSocket().apply {
        receiveBufferSize = BUFFER_SIZE
        bind(InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
    }
    private val sockets = CopyOnWriteArrayList<Socket>()
    @Volatile private var isUp = true
    /** While set, the connections stay open, but no data arrives. */
    @Volatile var isStalled = false
    val port: Int = server.localPort

    init {
        thread(isDaemon = true) {
            while (!server.isClosed) runCatching {
                val source = server.accept()
                sockets.add(source)
                if (!isUp) source.close()
                val target = Socket().apply { receiveBufferSize = BUFFER_SIZE }
                sockets.add(target)
                try {
                    target.connect(InetSocketAddress(InetAddress.getLoopbackAddress(), targetPort))
                } catch (error: IOException) {
                    source.close()
                    throw error
                }
                copy(source, target)
                copy(target, source)
            }
        }
    }

    private fun copy(from: Socket, to: Socket) = thread(isDaemon = true) {
        runCatching {
            val buffer = ByteArray(8_192)
            var nextAt = System.nanoTime()
            while (true) {
                val size = from.getInputStream().read(buffer)
                if (size < 0) break
                while (isStalled) Thread.sleep(5)
                to.getOutputStream().write(buffer, 0, size)
                nextAt = maxOf(nextAt, System.nanoTime()) + size * 1_000_000_000L / bytesPerSecond
                while (nextAt > System.nanoTime()) LockSupport.parkNanos(nextAt - System.nanoTime())
            }
        }
        listOf(from, to).forEach { it.close() }
    }

    fun interrupt() {
        isUp = false
        sockets.forEach { it.close() }
    }

    fun restore() {
        isUp = true
    }

    override fun close() {
        server.close()
        sockets.forEach { it.close() }
    }

    private companion object {
        // Small, so that the data waits at the sender
        const val BUFFER_SIZE = 65_536
    }
}
