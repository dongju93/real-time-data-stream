"""Kafka consumer 수명주기 관리 — 체결 CDC(#1·#2)와 이상 거래 결과(#13).

`confluent-kafka` 2.15 의 네이티브 async 클라이언트(`confluent_kafka.aio.AIOConsumer`)
를 사용한다. 내부적으로 librdkafka(C)의 blocking 호출을 ThreadPoolExecutor 로
감싸 코루틴으로 노출하므로, 이벤트 루프를 막지 않으면서 C 기반의 높은 처리량을
얻는다(개발 항목 #1 의 "confluent-kafka + executor" 방식을 라이브러리가 대신 수행).

구조: 토픽 하나를 읽는 공통 수명주기·오류 처리(`KafkaBatchConsumer`)와, 메시지
value 를 도메인 이벤트로 바꾸는 parser 를 분리했다. 같은 루프가

- `stock.public.stock_trades` → `parse_cdc_message` → `CdcTradeEvent` → ticker_router
- `stock.anomalies`           → `parse_anomaly_message` → `AnomalyEvent` → broadcaster

두 경로에 그대로 쓰인다. 파싱 로직은 각 도메인 모델 모듈(`realtime.model`,
`anomaly.model`)에 있고 의존은 messaging → *.model 단방향이다. fan-out 대상은
여기서 임포트하지 않고 `set_event_handler()` 콜백 seam 으로 주입받아, main.py
(조립 지점)가 연결한다 — 역방향 결합을 조립 지점에 몰아 순환 임포트를 피한다.
"""

import asyncio
from collections.abc import Callable

from confluent_kafka import KafkaError, KafkaException, Message
from confluent_kafka.aio import AIOConsumer

from anomaly.model import AnomalyEvent, AnomalyParseError, parse_anomaly_message
from realtime.model import CdcMessageParseError, CdcTradeEvent, parse_cdc_message
from utils.logger import logger_instance

from .config import KafkaSettings, load_anomaly_kafka_settings, load_kafka_settings

logger = logger_instance("kafka")

# 한 번의 consume() 호출로 최대 몇 건을 받을지. executor 왕복 비용을 배치에
# 분산해 처리량을 높인다. timeout 은 데이터가 없어도 루프가 주기적으로 깨어나
# 취소 신호에 응답하도록 하는 상한(초).
_CONSUME_BATCH_SIZE = 500
_CONSUME_TIMEOUT_SECONDS = 1.0
_CONSUME_INITIAL_BACKOFF_SECONDS = 0.5
_CONSUME_MAX_BACKOFF_SECONDS = 10.0
_CONSUME_FATAL_ERROR_THRESHOLD = 5
# 치명 오류 후 consumer 를 새로 만들어 다시 구독하기까지의 대기(지수 backoff, #19).
_RESTART_INITIAL_BACKOFF_SECONDS = 1.0
_RESTART_MAX_BACKOFF_SECONDS = 60.0


class FatalConsumerError(RuntimeError):
    """복구 불가능한 Kafka consumer 오류."""


class KafkaBatchConsumer[T]:
    """토픽 하나를 소비하는 **프로세스 내** 공유 consumer.

    연결마다 consumer 를 만드는 대신 프로세스당 공유 1개를 두어 1,000 동시연결
    (성능요구 #1)에서도 브로커 부담을 낮춘다. 파싱된 이벤트 배치는
    `set_event_handler()` 로 등록한 동기 핸들러가 받는다.

    multi-worker/replica 환경에서는 각 프로세스가 독립 consumer group 을 쓴다
    (`messaging.config.fanout_instance_group_id`). 동일 group 을 공유하면 Kafka 가
    파티션을 프로세스 간에 분할 할당해 로컬 구독자가 일부 이벤트를 놓친다.
    """

    def __init__(
        self,
        name: str,
        parser: Callable[[bytes | str | None], T | None],
        parse_errors: tuple[type[Exception], ...],
        settings_loader: Callable[[], KafkaSettings],
        settings: KafkaSettings | None = None,
        describe: Callable[[T], str] | None = None,
    ) -> None:
        self.name = name
        self._parser = parser
        self._parse_errors = parse_errors
        self._settings_loader = settings_loader
        self._describe = describe
        # 설정은 create() 시점에 확정한다(테스트에서 주입 가능하도록 인자 허용).
        self._settings: KafkaSettings | None = settings
        self._consumer: AIOConsumer | None = None
        self._consume_task: asyncio.Task[None] | None = None
        # 파싱된 이벤트 배치를 받을 핸들러(fan-out 연결점).
        # main.py 가 set_event_handler() 로 주입한다. 미설정이면 이벤트는 버려진다.
        self._on_events: Callable[[list[T]], None] | None = None
        # 운영 카운터: 수신·파싱 성공·정책상 무시·파싱 실패 누계.
        self._message_count: int = 0
        self._parsed_count: int = 0
        self._skipped_count: int = 0
        self._parse_failure_count: int = 0
        self._consume_error_count: int = 0
        self._recovering: bool = False
        self._fatal_error: BaseException | None = None
        self._started_at: float | None = None
        self._last_message_at: float | None = None
        self._restart_count: int = 0

    def set_event_handler(self, handler: Callable[[list[T]], None] | None) -> None:
        """파싱된 이벤트 배치를 받을 콜백을 등록한다.

        핸들러는 소비 루프(이벤트 루프 스레드)에서 **동기·논블로킹**으로 호출되므로
        여기서 블로킹하면 전체 소비가 멈춘다. `ticker_router.route`,
        `anomaly_broadcaster.publish` 가 이 계약을 만족한다.
        """
        self._on_events = handler

    @property
    def running(self) -> bool:
        return self._consumer is not None

    @property
    def fatal(self) -> bool:
        return self._fatal_error is not None

    def raise_if_fatal(self) -> None:
        """치명 consumer 오류가 있으면 스트림 계층으로 전파할 예외를 발생시킨다."""
        fatal_error = self._fatal_error
        if fatal_error is not None:
            raise FatalConsumerError(
                f"Kafka {self.name} consumer is in fatal state"
            ) from fatal_error

    def is_stale(self, max_age_seconds: float) -> bool:
        """consumer 가 복구 중이거나 일정 시간 새 Kafka 메시지를 못 받았는지 반환한다."""
        if self._consumer is None:
            return True
        if self._recovering:
            return True
        last_seen_at = self._last_message_at or self._started_at
        if last_seen_at is None:
            return False
        return asyncio.get_running_loop().time() - last_seen_at >= max_age_seconds

    def stats(self) -> dict[str, object]:
        """운영 가시성용 카운터 스냅샷(health/ready 응답에 노출)."""
        return {
            "running": self.running,
            "fatal": self.fatal,
            "recovering": self._recovering,
            "consumed": self._message_count,
            "parsed": self._parsed_count,
            "skipped": self._skipped_count,
            "parse_failures": self._parse_failure_count,
            "consume_errors": self._consume_error_count,
            "restarts": self._restart_count,
        }

    async def create(self) -> None:
        """AIOConsumer 를 생성·구독하고 백그라운드 소비 루프를 시작한다.

        반드시 실행 중인 이벤트 루프(=FastAPI lifespan) 안에서 호출해야 한다.
        AIOConsumer 생성자가 현재 이벤트 루프에 콜백을 바인딩하기 때문이다.
        """
        if self._consumer is not None:
            return

        self._fatal_error = None
        self._recovering = False
        self._consume_error_count = 0
        self._started_at = asyncio.get_running_loop().time()
        self._last_message_at = None

        settings = self._settings or self._settings_loader()
        self._settings = settings

        # 브로커가 잠시 죽어 있어도 여기서 예외가 나지 않는다. librdkafka 는
        # 백그라운드에서 지연 연결하므로, 앱은 기동되고 연결 실패는 소비 루프의
        # 에러 로그로 드러난다(운영 복원력).
        await self._open(settings)

        self._consume_task = asyncio.create_task(
            self._supervise(), name=f"kafka-{self.name}-consume-loop"
        )
        logger.info(
            f"Kafka {self.name} consumer subscribed to '{settings.topic}' "
            f"(bootstrap={settings.bootstrap_servers}, group={settings.group_id})",
            extra={"event": "kafka.consumer_started", "consumer": self.name},
        )

    async def _open(self, settings: KafkaSettings) -> None:
        self._consumer = AIOConsumer(settings.to_consumer_config())
        await self._consumer.subscribe([settings.topic])

    async def _supervise(self) -> None:
        """소비 루프를 돌리고, 치명 오류로 끝나면 consumer 를 새로 만들어 재시작한다.

        치명 상태(`fatal`)인 동안 스트림 계층은 연결을 오류로 닫는다(WS 1011,
        SSE `error`). 재생성에 성공하면 fatal 을 지워 새 연결을 다시 받는다.
        재생성 자체가 실패해도 backoff 를 늘려 계속 시도한다 — 브로커 장애는
        대개 일시적이고, 프로세스를 죽이는 것보다 스스로 회복하는 편이 낫다.
        """
        backoff = _RESTART_INITIAL_BACKOFF_SECONDS
        while True:
            try:
                await self._consume_loop()
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._fatal_error is None:
                    self._fatal_error = exc
                logger.error(
                    f"Kafka {self.name} consumer failed; restarting in {backoff:.1f}s",
                    extra={
                        "event": "kafka.consumer_fatal",
                        "consumer": self.name,
                        "error": repr(exc),
                        "restart_in_seconds": backoff,
                    },
                )

            while True:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _RESTART_MAX_BACKOFF_SECONDS)
                try:
                    await self._restart()
                    break
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error(
                        f"Kafka {self.name} consumer restart failed: {exc}",
                        extra={"event": "kafka.consumer_restart_failed",
                               "consumer": self.name},
                    )
            backoff = _RESTART_INITIAL_BACKOFF_SECONDS

    async def _restart(self) -> None:
        old = self._consumer
        self._consumer = None
        if old is not None:
            try:
                await old.close()
            except Exception as exc:
                logger.warning(f"Kafka {self.name} consumer close failed: {exc}")
        assert self._settings is not None
        await self._open(self._settings)
        self._fatal_error = None
        self._recovering = False
        self._restart_count += 1
        self._started_at = asyncio.get_running_loop().time()
        self._last_message_at = None
        logger.info(
            f"Kafka {self.name} consumer restarted",
            extra={"event": "kafka.consumer_restarted", "consumer": self.name,
                   "restarts": self._restart_count},
        )

    async def close(self) -> None:
        """소비 루프를 취소하고 consumer 를 정리한다."""
        if self._consume_task is not None:
            self._consume_task.cancel()
            # 취소가 실제로 완료될 때까지 대기(예외는 삼킨다).
            await asyncio.gather(self._consume_task, return_exceptions=True)
            self._consume_task = None

        if self._consumer is not None:
            # 오프셋 커밋 flush 및 group leave 를 포함한 정상 종료.
            await self._consumer.close()
            self._consumer = None
        self._recovering = False

        logger.info(
            f"Kafka {self.name} consumer closed "
            f"(consumed={self._message_count}, parsed={self._parsed_count}, "
            f"skipped={self._skipped_count}, "
            f"parse_failures={self._parse_failure_count}, "
            f"consume_errors={self._consume_error_count})"
        )

    async def _consume_loop(self) -> None:
        """브로커에서 메시지를 배치로 받아 처리한다.

        CancelledError 는 정상 종료 신호이므로 재전파한다. 그 외 예외는 루프를
        죽이지 않도록 로깅 후 지수 backoff 로 대기하고 계속한다(#6 오류 복구).
        """
        assert self._consumer is not None

        consecutive_errors = 0
        backoff = _CONSUME_INITIAL_BACKOFF_SECONDS

        while True:
            try:
                messages: list[Message] = await self._consumer.consume(
                    num_messages=_CONSUME_BATCH_SIZE,
                    timeout=_CONSUME_TIMEOUT_SECONDS,
                )
                consecutive_errors = 0
                backoff = _CONSUME_INITIAL_BACKOFF_SECONDS
                self._recovering = False
                self._handle_messages(messages)

            except asyncio.CancelledError:
                logger.info(f"Kafka {self.name} consume loop cancelled")
                raise
            except Exception as e:
                consecutive_errors += 1
                self._consume_error_count += 1
                self._recovering = True

                if (
                    self._is_fatal_consume_error(e)
                    or consecutive_errors >= _CONSUME_FATAL_ERROR_THRESHOLD
                ):
                    self._fatal_error = e
                    raise

                logger.warning(
                    f"Kafka {self.name} consume loop error; retrying in "
                    f"{backoff:.1f}s (consecutive_failures={consecutive_errors}): {e}",
                    extra={"event": "kafka.consume_error", "consumer": self.name,
                           "consecutive_failures": consecutive_errors},
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _CONSUME_MAX_BACKOFF_SECONDS)

    def _handle_messages(self, messages: list[Message]) -> None:
        """한 번의 consume() 결과를 파싱해 핸들러로 넘긴다(동기)."""
        if messages:
            self._last_message_at = asyncio.get_running_loop().time()

        valid = [msg for msg in messages if self._is_data_message(msg)]
        if not valid:
            return
        self._message_count += len(valid)
        events = self._process_batch(valid)
        # fan-out: 핸들러 오류가 소비 루프를 죽이지 않도록 격리한다.
        if events and self._on_events is not None:
            try:
                self._on_events(events)
            except Exception as e:
                logger.error(
                    f"Kafka {self.name} event handler failed "
                    f"for {len(events)} events: {e}"
                )

    def _is_fatal_consume_error(self, error: Exception) -> bool:
        """Kafka 가 fatal 로 표시한 오류와 내부 fatal 오류를 판별한다."""
        if isinstance(error, FatalConsumerError):
            return True
        if isinstance(error, KafkaError):
            return self._is_fatal_kafka_error(error)
        if isinstance(error, KafkaException) and error.args:
            kafka_error = error.args[0]
            if isinstance(kafka_error, KafkaError):
                return self._is_fatal_kafka_error(kafka_error)
        return False

    def _is_fatal_kafka_error(self, error: KafkaError) -> bool:
        fatal = getattr(error, "fatal", None)
        return bool(fatal()) if callable(fatal) else False

    def _is_data_message(self, message: Message) -> bool:
        """유효한 데이터 메시지면 True, 에러/파티션 끝이면 False.

        여기서는 Kafka 수준의 수신 유효성만 판별한다. payload 해석은
        `_process_batch` 가 호출하는 parser 의 몫이다.
        """
        error: KafkaError | None = message.error()
        if error is None:
            return True
        if self._is_fatal_kafka_error(error):
            raise FatalConsumerError(f"Fatal Kafka message error: {error.str()}")
        # 파티션 끝 도달은 정상 상황(에러 아님)이라 조용히 넘긴다.
        if error.code() != KafkaError._PARTITION_EOF:
            logger.warning(f"Kafka {self.name} message error: {error.str()}")
        return False

    def _process_batch(self, messages: list[Message]) -> list[T]:
        """배치를 도메인 이벤트로 변환하고 요약 로깅한다.

        파싱 실패는 배치를 멈추지 않는다 — 실패는 건수로 세고 마지막 오류만
        경고 한 줄로 남긴다(초당 수천 건 환경의 배치당 1줄 로깅 규약).
        """
        events: list[T] = []
        skipped = 0
        failed = 0
        last_error: Exception | None = None

        for message in messages:
            raw_value: bytes | None = message.value()
            try:
                event = self._parser(raw_value)
            except self._parse_errors as e:
                failed += 1
                last_error = e
                continue
            if event is None:
                # tombstone 이거나 정책상 무시하는 메시지.
                skipped += 1
            else:
                events.append(event)

        self._parsed_count += len(events)
        self._skipped_count += skipped
        self._parse_failure_count += failed

        last_message = messages[-1]
        sample = self._describe(events[-1]) if events and self._describe else None
        logger.info(
            f"Consumed {len(messages)} {self.name} messages "
            f"(parsed={len(events)}, skipped={skipped}, failed={failed}, "
            f"total_parsed={self._parsed_count}) "
            f"[partition={last_message.partition()} offset={last_message.offset()}] "
            f"sample={sample}"
        )
        if last_error is not None:
            logger.warning(
                f"{self.name} parse failures in batch: {failed} "
                f"(last error: {last_error})"
            )
        return events


def _describe_trade(event: CdcTradeEvent) -> str:
    return f"{event.ticker} {event.trade_type} {event.volume}@{event.price}"


def _describe_anomaly(event: AnomalyEvent) -> str:
    return f"{event.ticker} {event.anomaly_type} {event.severity}"


class StockTradeConsumer(KafkaBatchConsumer[CdcTradeEvent]):
    """`stock.public.stock_trades` Debezium CDC 토픽 consumer (#1·#2)."""

    def __init__(self, settings: KafkaSettings | None = None) -> None:
        super().__init__(
            name="stock-trades",
            parser=parse_cdc_message,
            parse_errors=(CdcMessageParseError,),
            settings_loader=load_kafka_settings,
            settings=settings,
            describe=_describe_trade,
        )


class AnomalyConsumer(KafkaBatchConsumer[AnomalyEvent]):
    """Flink 이상 거래 결과 토픽 consumer (#13)."""

    def __init__(self, settings: KafkaSettings | None = None) -> None:
        super().__init__(
            name="anomalies",
            parser=parse_anomaly_message,
            parse_errors=(AnomalyParseError,),
            settings_loader=load_anomaly_kafka_settings,
            settings=settings,
            describe=_describe_anomaly,
        )


# 앱 전역에서 공유하는 단일 consumer 인스턴스(db_pool 과 동일한 싱글턴 패턴).
stock_trade_consumer = StockTradeConsumer()
anomaly_consumer = AnomalyConsumer()
