package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore as SuspendingSemaphore
import kotlinx.coroutines.sync.withLock as withSuspendingLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.Call
import okhttp3.EventListener
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.io.InterruptedIOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.ArrayDeque
import java.util.UUID
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
    private val attemptTimeoutMillis: Long? = null,
    private val asyncClient: HttpClient? = null,
) : PaymentExternalSystemAdapter {

    companion object {
        private const val ACC_12_WINDOW_MILLIS = 50L
        private const val ACC_12_WINDOW_SIZE = 52
        private const val TIMING_SAMPLE_EVERY = 1_000

        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val emptyBody = RequestBody.create(null, ByteArray(0))
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    // Не более rateLimitPerSec вызовов провайдера в любом отрезке длиной 1 с + 10 мс запаса, лишние ждут разрешения.
    // Провайдер считает свою секунду по своим часам и получает запрос с сетевой задержкой:
    // без запаса 12-й вызов иногда попадал в его секунду (rate_limit_breached)
    private val rateWindow = Duration.ofMillis(1010)
    private val rateLimiter = SlidingWindowRateLimiter(
        rate = rateLimitPerSec.toLong(),
        window = rateWindow,
    )

    // Ждущие разрешения получают его по порядку прихода (честная блокировка). Без неё tickBlocking()
    // отдаёт освободившееся место случайному из ждущих, и на пиках «невезучие» заказы ждали дольше дедлайна
    private val rateLimiterQueue = ReentrantLock(true)
    private val asyncRateLimiterQueue = Mutex()
    private val asyncSendTimes = ArrayDeque<Long>(ACC_12_WINDOW_SIZE)
    private val asyncParallelLimiter = SuspendingSemaphore(parallelRequests)
    private val inFlight = AtomicInteger()
    private val firstAttempts = AtomicInteger()

    private class PaymentTiming(val acceptedAtMillis: Long) {
        var beforeSendMillis: Long? = null
        var sentAtNanos: Long? = null
        var httpMillis: Long? = null
    }

    init {
        if (asyncClient != null) {
            meterRegistry.gauge(
                "shop.payments.provider.in.flight", listOf(Tag.of("account", accountName)), inFlight,
            )
        }
    }

    private val durationBuckets = listOf(
        50L, 100, 200, 300, 500, 750, 1000, 1250, 1500, 2000, 2500, 3000, 4000, 5000, 6000,
    ).map(Duration::ofMillis) + if (asyncClient != null) {
        listOf(8L, 10, 12, 15, 20, 25, 30, 40, 50).map(Duration::ofSeconds)
    } else {
        emptyList()
    }

    // Длительность HTTP-попытки вместе с чтением тела. Таймауты видны отдельной серией.
    private val providerTimers = listOf("response", "timeout", "io_error").associateWith { outcome ->
        Timer.builder("shop.provider.duration")
            .tags("account", accountName, "outcome", outcome)
            .serviceLevelObjectives(*durationBuckets.toTypedArray())
            .register(meterRegistry)
    }

    // Не более parallelRequests вызовов провайдера одновременно, иначе провайдер отвечает
    // parallel_requests_limit_breached; fair = true слоты выдаются по очереди, ранние заказы не обгоняются поздними
    private val parallelLimiter = Semaphore(parallelRequests, true)

    // Исходящая нагрузка: сколько вызовов провайдера уходит (за каждый платим price)
    private val outgoingCounter = meterRegistry.counter("shop.payments.outgoing", "account", accountName)

    private val client = OkHttpClient.Builder()
        .eventListenerFactory {
            object : EventListener() {
                private val sample = Timer.start(meterRegistry)

                override fun callEnd(call: Call) {
                    sample.stop(providerTimers.getValue("response"))
                }

                override fun callFailed(call: Call, ioe: IOException) {
                    val outcome = if (ioe is InterruptedIOException) "timeout" else "io_error"
                    sample.stop(providerTimers.getValue(outcome))
                }
            }
        }
        .build()

    private val retryBudgetMillis = attemptTimeoutMillis ?: requestAverageProcessingTime.multipliedBy(2).toMillis()

    // Повторы всегда ограничиваем: каждая попытка стоит price. Не больше 3 попыток на оплату
    private val maxAttempts = 3

    // Исходы, после которых повтор может пройти: провайдер отказал (result = false, в том числе 429 и 5xx),
    // не дождались ответа или сетевая ошибка. Ошибка в самом запросе (прочие 4xx) от повтора не исправится
    private val retriable = setOf("fail", "timeout", "error")

    // Повторные вызовы провайдера (вторая и третья попытки)
    private val retryCounter = meterRegistry.counter("shop.payments.retries", "account", accountName)

    override suspend fun performPaymentAsync(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        submittedTransactionId: UUID?,
    ) {
        if (asyncClient == null) logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        // На повтор оставляем время минимум на одну попытку.
        var attempts = 1
        var outcome = pay(paymentId, amount, paymentStartedAt, deadline, submittedTransactionId = submittedTransactionId)
        while (outcome in retriable && attempts < maxAttempts && deadline - now() >= retryBudgetMillis) {
            attempts++
            outcome = pay(paymentId, amount, paymentStartedAt, deadline, retry = true)
        }
        completed(outcome)
    }

    // Одна попытка оплаты: свой transactionId, свои logSubmission / logProcessing. Возвращает исход попытки
    private suspend fun pay(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        retry: Boolean = false,
        submittedTransactionId: UUID? = null,
    ): String {
        val transactionId = submittedTransactionId ?: UUID.randomUUID()

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        if (submittedTransactionId == null) {
            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }
        }

        val url = "http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount"
        if (asyncClient != null) {
            val timing = if (!retry && firstAttempts.incrementAndGet() % TIMING_SAMPLE_EVERY == 0) {
                PaymentTiming(paymentStartedAt)
            } else {
                null
            }
            val outcome = payWithoutBlocking(asyncClient, url, paymentId, transactionId, deadline, retry, timing)
            if (timing != null) {
                logger.info(
                    "[{}] Payment timing outcome={} beforeSendMs={} httpMs={} sendToResultMs={}",
                    accountName, outcome, timing.beforeSendMillis, timing.httpMillis,
                    timing.sentAtNanos?.let { TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - it) },
                )
            }
            return outcome
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

        // Сначала слот окна (ждать можно долго), потом rate limiter (разрешение — прямо перед отправкой)
        // acquire() до try: если он не выполнился, finally не должен освобождать чужой слот
        parallelLimiter.acquire()
        try {
            // Разрешение берём непосредственно перед отправкой, чтобы между ним и приходом запроса к провайдеру не было лишней работы, которая могла бы сдвинуть запросы в одно окно провайдера
            rateLimiterQueue.withLock { rateLimiter.tickBlocking() }

            // После лимитеров бюджет мог сократиться.
            val remaining = deadline - now()
            if (remaining <= 0 || (retry && attemptTimeoutMillis != null && remaining < attemptTimeoutMillis)) {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = "Not enough time before the deadline.")
                }
                return "timeout"
            }

            val request = Request.Builder().url(url).post(emptyBody).build()
            val callTimeoutMillis = minOf(remaining, attemptTimeoutMillis ?: remaining)
            val call = client.newCall(request).apply { timeout().timeout(callTimeoutMillis, TimeUnit.MILLISECONDS) }
            countOutgoing(retry)
            call.execute().use { response ->
                return recordResponse(paymentId, transactionId, response.code, response.body?.string())
            }
        } catch (e: Exception) {
            return when (e) {
                // Не дождались ответа: истекло время до дедлайна (таймаут вызова) или таймаут сокета
                is InterruptedIOException -> {
                    logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                    }
                    "timeout"
                }

                else -> {
                    logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)

                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = e.message)
                    }
                    "error"
                }
            }
        } finally {
            parallelLimiter.release()
        }
    }

    private suspend fun payWithoutBlocking(
        httpClient: HttpClient,
        url: String,
        paymentId: UUID,
        transactionId: UUID,
        deadline: Long,
        retry: Boolean,
        timing: PaymentTiming?,
    ): String {
        val request = HttpRequest.newBuilder(URI.create(url)).POST(HttpRequest.BodyPublishers.noBody()).build()
        val response = try {
            // Дедлайн включает ожидание лимитеров и чтение всего ответа.
            withTimeoutOrNull(deadline - now()) {
                asyncParallelLimiter.withPermit {
                    val (sample, pending) = asyncRateLimiterQueue.withSuspendingLock {
                        // Ограничиваем пачки на всём прогоне и ждём истечения конкретного разрешения.
                        while (asyncSendTimes.size == ACC_12_WINDOW_SIZE && now() < deadline) {
                            val elapsed = System.nanoTime() - asyncSendTimes.first
                            val remaining = TimeUnit.MILLISECONDS.toNanos(ACC_12_WINDOW_MILLIS) - elapsed
                            if (remaining <= 0) {
                                asyncSendTimes.removeFirst()
                                break
                            }
                            delay((remaining - 1) / 1_000_000 + 1)
                        }
                        if (now() >= deadline) return@withTimeoutOrNull null
                        val sample = Timer.start(meterRegistry)
                        if (timing != null) {
                            timing.beforeSendMillis = now() - timing.acceptedAtMillis
                            timing.sentAtNanos = System.nanoTime()
                        }
                        asyncSendTimes.addLast(System.nanoTime())
                        val pending = httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                        countOutgoing(retry)
                        inFlight.incrementAndGet()
                        sample to pending
                    }

                    var outcome = "timeout"
                    try {
                        pending.await().also { outcome = "response" }
                    } catch (e: IOException) {
                        outcome = "io_error"
                        throw e
                    } finally {
                        inFlight.decrementAndGet()
                        val httpNanos = sample.stop(providerTimers.getValue(outcome))
                        if (timing != null) timing.httpMillis = TimeUnit.NANOSECONDS.toMillis(httpNanos)
                    }
                }
            }
        } catch (e: IOException) {
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Provider I/O error.")
            }
            return "error"
        }

        if (response == null) {
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Not enough time before the deadline.")
            }
            return "timeout"
        }
        return recordResponse(paymentId, transactionId, response.statusCode(), response.body())
    }

    private fun countOutgoing(retry: Boolean) {
        outgoingCounter.increment()
        if (retry) retryCounter.increment()
    }

    private fun recordResponse(paymentId: UUID, transactionId: UUID, status: Int, responseBody: String?): String {
        val body = try {
            mapper.readValue(responseBody, ExternalSysResponse::class.java)
        } catch (e: Exception) {
            ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
        }
        if (asyncClient == null) {
            logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")
        }
        paymentESService.update(paymentId) {
            it.logProcessing(body.result, now(), transactionId, reason = body.message)
        }
        return when {
            body.result -> "success"
            status in 400..499 && status != 429 -> "rejected"
            else -> "fail"
        }
    }

    // Завершённые оплаты по итоговому исходу (один раз на оплату, после всех попыток):
    // rate(completed) — Processing speed, incoming − completed — заказы внутри магазина
    private fun completed(outcome: String) =
        meterRegistry.counter("shop.payments.completed", "account", accountName, "outcome", outcome).increment()

    override fun processingSpeed(): Double {
        val sendRate = if (asyncClient != null) {
            ACC_12_WINDOW_SIZE * 1000.0 / ACC_12_WINDOW_MILLIS
        } else {
            rateLimitPerSec * 1000.0 / (rateWindow.toMillis() + 10)
        }
        return minOf(sendRate, parallelRequests * 1000.0 / requestAverageProcessingTime.toMillis())
    }

    override fun averageProcessingTime(): Duration = requestAverageProcessingTime

    override fun rateLimitPerSec() = rateLimitPerSec

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
