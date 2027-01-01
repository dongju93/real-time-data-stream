// 성능 요구사항 #1: 실시간 호가 전송(WebSocket) 점검 시나리오.
//
//   k6 run -e BASE_URL=ws://localhost:8000 -e VUS=1000 -e DURATION=2m performance/ws_load.js
//
// VU 하나가 WebSocket 연결 하나다. 각 연결은 ticker 를 하나 골라 tick=1 로 구독하고,
// 받은 캔들마다 서버 송신 시각(sent_at_ms)과 수신 시각의 차이를 잰다.
// DB 커밋 → 서버 도착 구간은 서버가 /api/v1/health/ready 의
// streams.realtime.commit_to_route_ms 로 따로 보고한다(docs/performance-scenarios.md).
import ws from "k6/ws";
import { check } from "k6";
import { Counter, Rate, Trend } from "k6/metrics";

const serverToClient = new Trend("ws_server_to_client_ms", true);
const candles = new Counter("ws_candles");
const okCandles = new Rate("ws_candle_ok");
const droppedEvents = new Trend("ws_dropped_events");

const TICKERS = (__ENV.TICKERS ||
  "AAPL,GOOGL,MSFT,AMZN,TSLA,NVDA,META,NFLX,ADBE,CRM,JPM,BAC,WFC,GS,MS,KO,PEP,MCD,SBUX,NKE")
  .split(",");

export const options = {
  scenarios: {
    connections: {
      executor: "constant-vus",
      vus: Number(__ENV.VUS || 1000),
      duration: __ENV.DURATION || "2m",
      gracefulStop: "10s",
    },
  },
  // 판정 기준은 지연뿐이다. 빈 윈도우(status=empty)는 그 초에 해당 ticker 체결이
  // 없었다는 정상 상태라 ws_candle_ok 는 참고용으로만 기록한다.
  thresholds: {
    ws_server_to_client_ms: ["p(95)<100"],
    checks: ["rate>0.99"],
  },
};

const baseUrl = (__ENV.BASE_URL || "ws://localhost:8000").replace(/\/$/, "");
const sessionSeconds = Number(__ENV.SESSION_SECONDS || 60);

export default function () {
  const ticker = TICKERS[(__VU - 1) % TICKERS.length];
  const response = ws.connect(`${baseUrl}/api/v1/stock/real-time`, null, (socket) => {
    socket.on("open", () => {
      socket.send(JSON.stringify({ ticker, tick: 1 }));
      socket.setTimeout(() => socket.close(), sessionSeconds * 1000);
    });
    socket.on("message", (raw) => {
      const receivedAt = Date.now();
      const message = JSON.parse(raw);
      if (message.type !== "candle_tick") {
        return;
      }
      candles.add(1);
      okCandles.add(message.status === "ok");
      droppedEvents.add(message.dropped_events || 0);
      if (typeof message.sent_at_ms === "number") {
        serverToClient.add(receivedAt - message.sent_at_ms);
      }
    });
  });
  check(response, { "websocket upgraded": (r) => r && r.status === 101 });
}
