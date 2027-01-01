"""ASGI 진입점: `uvicorn main:stock_streamer`.

라우트·수명주기·오류 처리는 `api/` 패키지에 있다.
"""

from api import create_app

stock_streamer = create_app()
