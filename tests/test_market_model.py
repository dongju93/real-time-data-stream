"""연속 생성 가격 모델: 정상 변동은 탐지 임계값 아래, 주입한 이상은 임계값 위."""

import numpy as np

from stock_generator import MarketModel, StockDataGenerator

TICKERS = ["AAPL", "MSFT"]


def _model(**settings: float) -> MarketModel:
    base = {
        "volatility": 0.0005,
        "mean_reversion": 0.01,
        "spike_probability": 0.0,
        "spike_magnitude": 0.08,
        "volume_spike_probability": 0.0,
        "volume_spike_multiplier": 20.0,
        "burst_probability": 0.0,
        "burst_trades": 600,
    }
    base.update(settings)
    return MarketModel(TICKERS, np.random.default_rng(7), 100.0, 500.0, base)


def test_normal_prices_stay_within_detection_threshold() -> None:
    model = _model()
    prices = np.array([model.next_price("AAPL") for _ in range(5000)])
    window = 600
    rolling_mean = np.convolve(prices, np.ones(window) / window, mode="valid")
    deviation = np.abs(prices[window - 1 :] - rolling_mean) / rolling_mean

    # 기본 임계값 5% 에 걸리는 정상 체결이 없어야 한다
    assert deviation.max() < 0.05


def test_injected_price_spike_exceeds_threshold() -> None:
    model = _model(spike_probability=1.0)
    baseline = _model().next_price("AAPL")
    spiked = model.next_price("AAPL")

    assert abs(spiked - baseline) / baseline > 0.05


def test_volume_spike_and_burst() -> None:
    model = _model(volume_spike_probability=1.0, burst_probability=1.0)
    assert model.next_volume(100) == 2000
    assert model.burst_ticker() in TICKERS


def test_generator_adds_burst_trades_for_one_ticker() -> None:
    generator = StockDataGenerator(
        tickers=TICKERS,
        trade_types=["BUY", "SELL"],
        market_code="NASDAQ",
        currency_code="USD",
        rng=np.random.default_rng(1),
        market_model=_model(burst_probability=1.0, burst_trades=50),
    )
    trades = generator.generate_distributed_trades(100)

    assert len(trades) == 150
    assert all(t.ticker in TICKERS for t in trades)
    assert all(t.market_code == "NASDAQ" for t in trades)


def test_generator_batches_are_not_identical() -> None:
    generator = StockDataGenerator()
    first = [t.price for t in generator.generate_trade_batch(50)]
    second = [t.price for t in generator.generate_trade_batch(50)]
    # 예전 구현은 매번 seed 42 로 같은 가격 배열을 만들었다
    assert first != second
