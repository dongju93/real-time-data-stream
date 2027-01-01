"""프로세스 종료 신호를 장기 연결(SSE·WebSocket)에 먼저 알리는 장치 (#16·#19).

uvicorn 은 SIGTERM/SIGINT 를 받으면 새 연결을 막고 **진행 중인 요청이 끝나기를
기다린 뒤** lifespan shutdown 을 실행한다. SSE·WebSocket 은 스스로 끝나지 않으므로
lifespan shutdown 에서 정리하면 너무 늦다(`timeout_graceful_shutdown` 까지 멈추거나
강제 종료된다).

그래서 lifespan 시작 시 uvicorn 이 설치한 신호 핸들러 앞에 우리 핸들러를 끼운다.
신호가 오면 이벤트 루프 스레드에서 등록된 콜백(예: broadcaster.close)을 실행해
연결들이 `shutdown` 이벤트/close frame 을 보내고 스스로 끝나게 한 다음, 원래
uvicorn 핸들러를 그대로 호출한다.

신호 핸들러는 메인 스레드에서만 설치할 수 있다. 테스트(TestClient 는 별도 스레드)
처럼 설치할 수 없는 환경에서는 조용히 건너뛰고 `trigger()` 로 직접 발동시킬 수 있다.
"""

import asyncio
import signal
import threading
from collections.abc import Callable
from types import FrameType
from typing import Any

from .logger import logger_instance

logger = logger_instance("lifecycle")

_SIGNALS = (signal.SIGINT, signal.SIGTERM)


class ShutdownCoordinator:
    def __init__(self) -> None:
        self._callbacks: list[Callable[[], None]] = []
        self._previous: dict[int, Any] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._event: asyncio.Event | None = None
        self._triggered = False

    def add_callback(self, callback: Callable[[], None]) -> None:
        """종료 신호 시 이벤트 루프 스레드에서 호출할 동기 콜백을 등록한다."""
        self._callbacks.append(callback)

    def install(self) -> bool:
        """현재 이벤트 루프에 묶고 신호 핸들러를 체인으로 설치한다."""
        self._loop = asyncio.get_running_loop()
        self._event = asyncio.Event()
        self._triggered = False
        if threading.current_thread() is not threading.main_thread():
            return False
        for sig in _SIGNALS:
            previous = signal.getsignal(sig)
            self._previous[sig] = previous
            signal.signal(sig, self._handle_signal)
        return True

    def uninstall(self) -> None:
        for sig, previous in self._previous.items():
            try:
                signal.signal(sig, previous)
            except (ValueError, TypeError):
                pass
        self._previous.clear()
        self._callbacks.clear()

    def _handle_signal(self, signum: int, frame: FrameType | None) -> None:
        loop = self._loop
        if loop is not None and not loop.is_closed():
            loop.call_soon_threadsafe(self.trigger)
        previous = self._previous.get(signum)
        if callable(previous):
            previous(signum, frame)
        elif previous == signal.SIG_DFL and signum == signal.SIGINT:
            raise KeyboardInterrupt

    def trigger(self) -> None:
        """종료를 알린다(멱등). 이벤트 루프 스레드에서 호출해야 한다."""
        if self._triggered:
            return
        self._triggered = True
        logger.info("Shutdown requested; closing long-lived streams")
        if self._event is not None:
            self._event.set()
        for callback in list(self._callbacks):
            try:
                callback()
            except Exception as exc:
                logger.error(f"Shutdown callback failed: {exc}")

    @property
    def triggered(self) -> bool:
        return self._triggered

    async def wait(self) -> None:
        if self._event is None:
            # install() 전이면 영원히 대기(종료 신호가 올 수 없음).
            await asyncio.Event().wait()
            return
        await self._event.wait()


shutdown_coordinator = ShutdownCoordinator()
