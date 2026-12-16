package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import org.springframework.stereotype.Component
import ru.quipy.common.utils.NamedThreadFactory
import java.io.IOException
import java.net.http.HttpResponse
import java.util.ArrayDeque
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

@Component
class PaymentSendPacer {
    companion object {
        const val WINDOW_MILLIS = 50L
        private const val WINDOW_SIZE = 52
        private const val QUEUE_CAPACITY = 1_024
        val ratePerSecond = WINDOW_SIZE * 1000.0 / WINDOW_MILLIS
    }

    private class PendingSend(
        val latestStartAt: Long,
        val start: () -> CompletableFuture<HttpResponse<String>>,
        val onComplete: (Throwable?) -> Unit,
    ) {
        val response = CompletableFuture<HttpResponse<String>?>()
        val waiting = AtomicBoolean(true)
    }

    private val dispatcher = Executors.newSingleThreadScheduledExecutor(NamedThreadFactory("payment-send"))
        .asCoroutineDispatcher()
    private val scope = CoroutineScope(SupervisorJob() + dispatcher)
    private val queue = Channel<PendingSend>(QUEUE_CAPACITY, onUndeliveredElement = { it.response.cancel(false) })
    private val waiting = AtomicInteger()
    private val sendTimes = ArrayDeque<Long>(WINDOW_SIZE)
    private val sender by lazy { scope.launch(start = CoroutineStart.LAZY) { for (task in queue) dispatch(task) } }

    fun estimatedWaitMillis(preparing: Int): Long {
        val ahead = (preparing + waiting.get()).toLong()
        return (ahead / WINDOW_SIZE + 1) * WINDOW_MILLIS
    }

    suspend fun send(
        latestStartAt: Long,
        parallelLimiter: Semaphore,
        start: () -> CompletableFuture<HttpResponse<String>>,
        onComplete: (Throwable?) -> Unit,
    ): HttpResponse<String>? {
        if (now() >= latestStartAt) return null
        val task = PendingSend(latestStartAt, start, onComplete)
        waiting.incrementAndGet()
        sender.start()
        return try {
            parallelLimiter.withPermit {
                queue.send(task)
                task.response.await()
            }
        } finally {
            task.response.cancel(false)
            leaveQueue(task)
        }
    }

    private suspend fun dispatch(task: PendingSend) {
        try {
            if (!awaitSlot(task) || task.response.isDone || now() >= task.latestStartAt) {
                task.response.complete(null)
                return
            }
            leaveQueue(task)
            sendTimes.addLast(System.nanoTime())
            val pending = task.start()
            task.response.whenComplete { _, _ ->
                if (task.response.isCancelled) pending.cancel(true)
            }
            pending.whenComplete { response, failure ->
                try {
                    task.onComplete(failure)
                } finally {
                    if (failure == null) task.response.complete(response)
                    else task.response.completeExceptionally(failure)
                }
            }
        } catch (e: CancellationException) {
            task.response.cancel(false)
            throw e
        } catch (e: Exception) {
            task.response.completeExceptionally(IOException("Provider request could not be started.", e))
        } finally {
            leaveQueue(task)
        }
    }

    private suspend fun awaitSlot(task: PendingSend): Boolean {
        while (!task.response.isDone && now() < task.latestStartAt) {
            if (sendTimes.size < WINDOW_SIZE) return true
            val remaining = TimeUnit.MILLISECONDS.toNanos(WINDOW_MILLIS) - (System.nanoTime() - sendTimes.first)
            if (remaining <= 0) {
                sendTimes.removeFirst()
            } else {
                delay(minOf((remaining - 1) / 1_000_000 + 1, task.latestStartAt - now()))
            }
        }
        return false
    }

    private fun leaveQueue(task: PendingSend) {
        if (task.waiting.compareAndSet(true, false)) waiting.decrementAndGet()
    }

    @PreDestroy
    fun close() {
        queue.cancel()
        scope.cancel()
        dispatcher.close()
    }
}
