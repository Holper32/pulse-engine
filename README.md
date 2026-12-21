# PulseEngine

Высоконагруженный учебно-практический движок обработки финансовых транзакций и телеметрии на чистой **Java (JDK 21+)** без Spring и сторонних библиотек. 

Цель проекта — на практике закрыть все ключевые темы современной многопоточности в Java: от базовых блокировок, JMM и `VarHandle` до `ForkJoinPool`, `CompletableFuture` и виртуальных потоков (Project Loom).

---

## 🛠 Технологический стек и ограничения

* **Java:** JDK 21+
* **Сборка:** Gradle / Maven
* **Тестирование:** JUnit 5
* **Ограничения:** только стандартная библиотека `java.util.concurrent`, `java.lang.invoke.VarHandle` и API Java 21+. В отдельных этапах действуют явные запреты на готовые классы (указаны ниже).

---

## 🏗 Архитектура конвейера

```text
[ Входящий поток (Virtual Threads + Semaphore + ThreadLocal) ]
                              |
                              v
[ BoundedRingBuffer (ReentrantLock + 2 Condition) ]
                              |
              +---------------+---------------+
              v                               v
[ LedgerService ]                   [ MarketDataCache ]
(Deadlock-free + LongAdder)         (StampedLock + VarHandle + ABA)
              |                               |
              +---------------+---------------+
                              v
[ EnrichmentPipeline (Custom ThreadPoolExecutor + CompletableFuture) ]
                              |
                              v
[ ReportAggregator (ForkJoinPool + RecursiveTask) ]
```

---

## 📋 Подробное техническое задание

### Этап 1. Самописная блокирующая очередь (`BoundedRingBuffer`)
**Закрываемые темы:** `ReentrantLock`, раздельные очереди ожидания `Condition`, защита от ложных пробуждений (*spurious wakeups*), кооперативная отмена (`lockInterruptibly`).

Реализовать потокобезопасный кольцевой буфер фиксированной емкости поверх обычного массива `Object[]`. **Использовать готовые очереди из `java.util.concurrent` (например, `ArrayBlockingQueue`) в этом классе запрещено.**

```java
public interface BoundedQueue<T> {
    void put(T item) throws InterruptedException;
    T take() throws InterruptedException;
    boolean offer(T item, long timeout, TimeUnit unit) throws InterruptedException;
    T poll(long timeout, TimeUnit unit) throws InterruptedException;
    int size();
}
```

**Требования:**
* Использовать один `ReentrantLock` и два отдельных `Condition`: `notFull` (для писателей) и `notEmpty` (для читателей).
* Захват лока выполнять через `lock.lockInterruptibly()`, чтобы поток, ожидающий очереди, можно было корректно прервать.
* Ожидание в `await()` и `awaitNanos()` оборачивать строго в цикл `while`, а не в `if`.
* Пробуждать противоположную группу потоков точечно (`notEmpty.signal()` после вставки, `notFull.signal()` после извлечения), а не через `signalAll()`.

---

### Этап 2. Реестр счетов и движок переводов (`LedgerService`)
**Закрываемые темы:** предотвращение Deadlock через глобальный порядок блокировок и `TIE_LOCK`, безопасная публикация (`final`-поля), `AtomicLong` vs `LongAdder`.

Реализовать класс счета `Account` (с балансом в копейках/центах `long`) и сервис переводов `LedgerService`.

**Требования:**
* **Безопасная публикация:** результат перевода возвращать в виде неизменяемого `record TransactionReceipt(long txId, long fromId, long toId, long amount, Instant timestamp)` без утечки `this` при конструировании.
* **Генерация ID:** сквозной монотонно возрастающий номер транзакции `txId` генерировать через `AtomicLong` — каждый перевод должен получать строго уникальный номер.
* **Горячие метрики:** подсчет общего количества успешных переводов, количества отклоненных переводов (недостаточно средств) и суммарного оборота вести через `LongAdder`.
* **Защита от Deadlock:** в методе `transfer(Account from, Account to, long amount)` блокировать оба счета с помощью `ReentrantLock` в строгом порядке возрастания `System.identityHashCode(account)`. На случай редкой коллизии хешей предусмотреть общий лок-арбитр `TIE_LOCK`.

---

### Этап 3. Кэш котировок с оптимистичным чтением (`MarketDataCache`)
**Закрываемые темы:** `StampedLock` (оптимистичное чтение и повышение лока), `VarHandle` (`getAcquire`/`setRelease` и CAS), проблема ABA и `AtomicStampedReference`.

Реализовать справочник рыночных цен по тикерам (`Map` из тикера в пару `(double bid, double ask)`), где 95% потоков только читают котировки, а 5% — обновляют их.

**Требования:**
* **Оптимистичное чтение:** метод `getQuote(String ticker)` должен сначала вызывать `stampedLock.tryOptimisticRead()`, считывать значения и проверять `stampedLock.validate(stamp)`. Только при провале валидации откатываться на обычный `readLock()`.
* **Атомарное обновление с повышением лока:** реализовать метод `updateIfChanged(String ticker, double newBid, double newAsk)` с попыткой конвертации блокировки через `tryConvertToWriteLock(stamp)`.
* **Защита от ABA:** добавить хранение последнего актуального снапшота стакана цен в `AtomicStampedReference`. При каждом обновлении увеличивать номер версии (`stamp`), чтобы откат цены `100 -> 105 -> 100` корректно распознавался как новое состояние.
* **Работа с памятью через `VarHandle`:** добавить флаг состояния кэша `private volatile boolean active` и управлять им через `VarHandle` в режимах `setRelease` при запуске и `getAcquire` при проверке в рабочих потоках (без дорогого барьера `StoreLoad`).

---

### Этап 4. Входной шлюз на виртуальных потоках (`IngestionGateway`)
**Закрываемые темы:** Virtual Threads (Java 21+), предотвращение *pinning*, `Semaphore` (троттлинг), `ThreadLocal` и защита от утечек памяти.

Реализовать приемник входящих событий, который на каждый запрос запускает виртуальный поток через `Executors.newVirtualThreadPerTaskExecutor()`.

**Требования:**
* **Никакого pinning:** внутри виртуальных потоков запрещено использовать `synchronized` вокруг операций, имитирующих сетевой I/O (`Thread.sleep` или ожидание ответа). Использовать только `ReentrantLock` и примитивы `java.util.concurrent`.
* **Ограничение параллелизма (Rate Limiting):** перед обращением к внешнему сервису антифрода (имитация задержки 20–50 мс) поток должен получить разрешение у `Semaphore` с лимитом в 10 одновременных запросов.
* **Контекст трассировки:** при входе в шлюз генерировать `traceId` (UUID) и сохранять его в `ThreadLocal`. Глубоко по стеку вызова (внутри сервиса логирования или антифрода) читать `traceId` из этого `ThreadLocal` без передачи через аргументы методов. Гарантированно очищать `ThreadLocal` в блоке `finally`.

---

### Этап 5. Асинхронный конвейер обогащения (`EnrichmentPipeline`)
**Закрываемые темы:** ручная настройка `ThreadPoolExecutor` (ограниченная очередь + `CallerRunsPolicy` + именованная `ThreadFactory`), цепочки `CompletableFuture` (`thenCompose`, `thenCombine`, `orTimeout`, `exceptionally`, `allOf`).

После базовой валидации каждая транзакция должна быть асинхронно обогащена данными из двух независимых источников (профиль клиента и кредитный лимит).

**Требования:**
* **Кастомный пул потоков:** создать `ThreadPoolExecutor` с параметрами `corePoolSize = 4`, `maximumPoolSize = 8`, ограниченной очередью `ArrayBlockingQueue` на 50 задач, кастомной `ThreadFactory` (имена потоков: `enrichment-worker-1`, `enrichment-worker-2`...) и политикой отказа `ThreadPoolExecutor.CallerRunsPolicy`. **Запрещено использовать фабричные методы `Executors.newFixedThreadPool` / `newCachedThreadPool`.**
* **Пайплайн `CompletableFuture`:**
  1. Асинхронно получить `UserProfile` по `userId` (`supplyAsync` с передачей своего пула).
  2. На основе полученного `UserProfile` через `thenCompose` запустить второй зависимый асинхронный запрос за историей операций.
  3. Параллельно с шагами 1–2 запустить запрос `CreditLimit` и объединить оба результата через `thenCombine`.
  4. Повесить жесткий таймаут `orTimeout(200, TimeUnit.MILLISECONDS)` и аварийный фолбэк через `exceptionally`, который при таймауте или ошибке возвращает профиль с базовым лимитом по умолчанию, не роняя весь батч.
  5. Реализовать пакетную обработку списка из 20 транзакций через `CompletableFuture.allOf(...)` с возвратом итогового `List` обогащенных объектов.

---

### Этап 6. Аналитический движок на Fork/Join (`ReportAggregator`)
**Закрываемые темы:** `ForkJoinPool`, `RecursiveTask`, алгоритм *work-stealing*, выбор порога отсечения (`THRESHOLD`).

Реализовать генератор аналитического отчета по массиву из **5 000 000** транзакций (`TransactionReceipt[]`), который за один проход вычисляет общую сумму, максимальный перевод и количество транзакций, превышающих заданный порог аномалии.

**Требования:**
* Наследоваться от `RecursiveTask` и реализовать разделение массива пополам.
* Задать константу отсечения `THRESHOLD = 10_000` — ниже этого размера массива задача должна считаться обычным линейным циклом без дальнейшего дробления.
* Соблюдать правильный порядок вызовов: `left.fork()`, затем `right.compute()` в текущем потоке, затем `left.join()`.
* Сравнить время выполнения своего `RecursiveTask` с обычным однопоточным циклом и `Arrays.stream(data).parallel()`.

---

### Этап 7. Координация фаз и Graceful Shutdown (`PulseEngineRunner`)
**Закрываемые темы:** `CountDownLatch`, `CyclicBarrier`, `Phaser`, двухфазное завершение пулов потоков и корректная обработка `InterruptedException`.

Собрать управляющий класс, который запускает всю систему целиком, проводит многофазную симуляцию нагрузки и корректно останавливает все компоненты.

**Требования:**
* **Одновременный старт (`CountDownLatch`):** создать 32 потока-генератора нагрузки. Все они должны дойти до точки старта и ждать сигнала `startGate.await()`, пока главный поток не вызовет `startGate.countDown()`.
* **Пошаговая сверка (`CyclicBarrier`):** разбить симуляцию на 5 раундов по 20 000 операций. В конце каждого раунда рабочие потоки встречаются на `CyclicBarrier`, где `barrierAction` проверяет, что общая сумма денег на всех счетах в системе строго равна начальной эмиссии.
* **Динамические воркеры (`Phaser`):** добавить 4 фоновых воркера-аудитора на базе `Phaser`. После 2-й фазы два аудитора должны досрочно выйти из работы через `arriveAndDeregister()`, а еще один новый аудитор — подключиться через `register()`.
* **Двухфазный Graceful Shutdown:** при остановке движка сначала прекратить прием новых запросов в `IngestionGateway`, дождаться опустошения `BoundedRingBuffer`, затем остановить `ThreadPoolExecutor` по канонической схеме: `shutdown()` → `awaitTermination(5, SECONDS)` → принудительный `shutdownNow()` при зависании.

---

## ✅ Обязательные проверочные тесты (JUnit 5)

1. **Тест денежного инварианта:** 100 счетов, по 10 000 единиц на каждом (итого `1 000 000`), 32 потока делают 200 000 случайных переводов между случайными счетами (включая переводы самому себе и встречные `A -> B` / `B -> A`). В конце сумма всех балансов обязана остаться ровно `1 000 000`.
2. **Тест обнаружения Deadlock:** написать временный метод `brokenTransfer` (где локи берутся в порядке `from`, затем `to` без сортировки), запустить его в тесте и программно поймать взаимную блокировку через `ManagementFactory.getThreadMXBean().findDeadlockedThreads()`, выведя стектрейсы заблокированных потоков в консоль.
3. **Тест на таймаут и устойчивость пула:** в `EnrichmentPipeline` замокать внешний сервис так, чтобы каждый 5-й запрос зависал на 5 секунд. Убедиться, что батч из 50 запросов завершается меньше чем за 1 секунду за счет `orTimeout` и фолбэков.
4. **Тест на Graceful Shutdown:** закинуть в буфер 1 000 задач, сразу вызови остановку системы и проверь по счетчику `LongAdder`, что ни одна принятая в буфер задача не потерялась и все 1 000 были доведены до конца перед остановкой пулов.

---

## 📊 Чек-лист прогресса

- [ ] Этап 1: `BoundedRingBuffer` (`ReentrantLock` + 2 `Condition`)
- [ ] Этап 2: `LedgerService` (Deadlock-free + `AtomicLong` + `LongAdder`)
- [ ] Этап 3: `MarketDataCache` (`StampedLock` + `VarHandle` + `AtomicStampedReference`)
- [ ] Этап 4: `IngestionGateway` (Virtual Threads + `Semaphore` + `ThreadLocal`)
- [ ] Этап 5: `EnrichmentPipeline` (Custom `ThreadPoolExecutor` + `CompletableFuture`)
- [ ] Этап 6: `ReportAggregator` (`ForkJoinPool` + `RecursiveTask`)
- [ ] Этап 7: `PulseEngineRunner` (`CountDownLatch` + `CyclicBarrier` + `Phaser` + Graceful Shutdown)
- [ ] Стресс-тесты JUnit 5 (4 теста)