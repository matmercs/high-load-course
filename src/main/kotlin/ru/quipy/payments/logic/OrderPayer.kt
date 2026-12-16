package ru.quipy.payments.logic

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.LeakyBucketMeter
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.domain.Event
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentSubmittedEvent
import java.time.Duration
import java.util.*
import java.util.concurrent.ExecutorService
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
        private const val PAYMENT_WORKERS = 110
        private const val PAYMENT_EXECUTOR_NAME = "payment-submission-executor"
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var meterRegistry: MeterRegistry

    @Autowired
    private lateinit var paymentAccounts: List<PaymentExternalSystemAdapter>

    @Autowired
    private lateinit var paymentSendPacer: PaymentSendPacer

    private val combineFirstSubmission by lazy { paymentAccounts.singleOrNull()?.name() == "acc-12" }

    @Value("\${payment.service-name}")
    private lateinit var serviceName: String

    // Rate limiter на входе — leaky bucket (meter): каждый принятый заказ доливает 1, ведро вытекает со скоростью,
    // с которой мы гарантированно отправляем к провайдеру (для acc-23 ≈ 10.8 в секунду)
    private val bucket by lazy { LeakyBucketMeter(paymentAccounts.sumOf { it.processingSpeed() }) }

    // После ответа провайдера продолжаем обработку оплаты на пуле для блокирующих операций с БД.
    private val paymentScope = CoroutineScope(SupervisorJob() + Dispatchers.IO.limitedParallelism(PAYMENT_WORKERS))

    @PreDestroy
    fun cancelPayments() {
        paymentScope.cancel()
    }

    private val blockingRejectionHandler = CallerBlockingRejectedExecutionHandler()
    private lateinit var saturatedCounter: Counter
    private lateinit var monitoredPaymentExecutor: ExecutorService

    // Вызов провайдера блокирующий: 110 запросов/с * 1 с ответа = 110 потоков
    private val paymentExecutor = ThreadPoolExecutor(
        PAYMENT_WORKERS,
        PAYMENT_WORKERS,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(8_000),
        NamedThreadFactory(PAYMENT_EXECUTOR_NAME),
        { task, executor ->
            saturatedCounter.increment()
            blockingRejectionHandler.rejectedExecution(task, executor)
        }
    )

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        // Входящая нагрузка (Submit rate): заказ пришёл на оплату
        meterRegistry.counter("shop.payments.incoming").increment()
        monitoredPaymentExecutor.submit {
            val submittedTransactionId = createPayment(orderId, amount, paymentId, createdAt)
            logger.trace("Payment $paymentId for order $orderId created.")

            // Начинаем в воркере и отдаём его при первом асинхронном ожидании.
            paymentScope.launch(start = CoroutineStart.UNDISPATCHED) {
                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline, submittedTransactionId)
            }
        }
        return createdAt
    }

    private fun createPayment(orderId: UUID, amount: Int, paymentId: UUID, acceptedAt: Long): UUID? {
        if (!combineFirstSubmission) {
            paymentESService.create { it.create(paymentId, orderId, amount) }
            return null
        }

        // Записываем первое создание и отправку вместе, до HTTP-вызова.
        val transactionId = UUID.randomUUID()
        val createAndSubmit: (PaymentAggregateState) -> List<Event<PaymentAggregate>> = { state ->
            val submittedAt = now()
            listOf(
                state.create(paymentId, orderId, amount),
                PaymentSubmittedEvent(
                    paymentId = paymentId,
                    success = true,
                    orderId = orderId,
                    transactionId = transactionId,
                    startedAt = submittedAt,
                    spentInQueueDuration = Duration.ofMillis(submittedAt - acceptedAt),
                ),
            )
        }
        paymentESService.create<Event<PaymentAggregate>>(command = createAndSubmit)
        return transactionId
    }

    // Gauge: сколько заказов сейчас внутри магазина
    // PostConstruct = вызови этот метод один раз, сразу после того как бин создан и в него внедрены все зависимости
    // потому что meterRegistry уже должен быть внедрен
    @PostConstruct
    fun registerMetrics() {
        meterRegistry.gauge("shop.payments.inside", this) { it.inside() }
        saturatedCounter = meterRegistry.counter("shop.payment.executor.saturated", "service", serviceName)
        monitoredPaymentExecutor = ExecutorServiceMetrics.monitor(
            meterRegistry, paymentExecutor, PAYMENT_EXECUTOR_NAME, Tag.of("service", serviceName)
        )
    }

    // Внутри магазина = принятые (incoming) − завершённые (completed) в любом статусе
    private fun inside() = meterRegistry.counter("shop.payments.incoming").count() -
        meterRegistry.find("shop.payments.completed").counters().sumOf { it.count() }

    // Back pressure: место в ведре есть - null, нет - момент (мс) для Retry-After.
    // Размер ведра - сколько заказов провайдер примет, пока заказ ещё может ждать (дедлайн − худший ответ),
    // но не меньше одной секунды провайдера: тест 1 (2.5 с) - 11, тест 2 (13 с) - 121, тест 3 (26 с) - 264
    fun retryAfterIfOverloaded(deadline: Long): Long? {
        val rate = paymentAccounts.sumOf { it.rateLimitPerSec() }
        // Ответ провайдера - от 0 до 2 средних (для acc-23 до 2 с)
        val worstResponse = paymentAccounts.maxOf { it.averageProcessingTime() }.multipliedBy(2)
        if (combineFirstSubmission) {
            val now = now()
            val wait = paymentSendPacer.estimatedWaitMillis(paymentExecutor.queue.size + PAYMENT_WORKERS)
            if (wait + worstResponse.toMillis() > deadline - now) {
                meterRegistry.counter("shop.payments.rejected").increment()
                return now + PaymentSendPacer.WINDOW_MILLIS
            }
            return null
        }
        val canWaitSec = (deadline - now() - worstResponse.toMillis()) / 1000.0
        val waitMs = bucket.tryAdd(rate * maxOf(1.0, canWaitSec)) ?: return null

        meterRegistry.counter("shop.payments.rejected").increment()
        // Retry-After - момент, когда в ведре освободится место
        return now() + waitMs
    }
}
