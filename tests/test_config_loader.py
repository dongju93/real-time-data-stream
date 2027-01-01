"""env.toml 단일 설정 + 환경 변수 override(#17) 회귀 테스트."""

from pathlib import Path

import pytest

from utils import config_loader


@pytest.fixture
def config_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "custom.toml"
    path.write_text(
        """
[database.connection]
host = "db"
port = 5432

[database.credentials]
user = "app"
password = "from-file"

[kafka.consumer]
enable_auto_commit = true
""",
        encoding="utf-8",
    )
    monkeypatch.setenv(config_loader.CONFIG_FILE_ENV, str(path))
    config_loader.reset_config_cache()
    yield path
    config_loader.reset_config_cache()


def test_explicit_config_file_is_used(config_file: Path) -> None:
    assert config_loader.get_config("database", "connection", "host") == "db"


def test_env_override_replaces_file_value(
    config_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RTDS__DATABASE__CREDENTIALS__PASSWORD", "from-env")
    monkeypatch.setenv("RTDS__DATABASE__CONNECTION__PORT", "6543")
    monkeypatch.setenv("RTDS__KAFKA__CONSUMER__ENABLE_AUTO_COMMIT", "false")
    config_loader.reset_config_cache()

    assert config_loader.get_config("database", "credentials", "password") == "from-env"
    # TOML 리터럴로 해석되어 타입이 유지된다
    assert config_loader.get_config("database", "connection", "port") == 6543
    assert config_loader.get_config("kafka", "consumer", "enable_auto_commit") is False


def test_env_override_can_add_new_keys(
    config_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RTDS__FLINK__JOB__PARALLELISM", "2")
    config_loader.reset_config_cache()

    # 파일에 없는 키는 타입을 알 수 없으므로 문자열로 두고, 읽는 모델이 변환한다
    assert config_loader.get_config("flink", "job", "parallelism") == "2"
    assert config_loader.get_section("flink", "job") == {"parallelism": "2"}


def test_numeric_secret_stays_string(
    config_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RTDS__DATABASE__CREDENTIALS__PASSWORD", "123456")
    monkeypatch.setenv("RTDS__DATABASE__CREDENTIALS__USER", "true")
    config_loader.reset_config_cache()

    assert config_loader.get_config("database", "credentials", "password") == "123456"
    assert config_loader.get_config("database", "credentials", "user") == "true"


def test_malformed_override_name_fails_fast(
    config_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RTDS__DATABASE__PASSWORD", "oops")
    config_loader.reset_config_cache()

    with pytest.raises(ValueError, match="Invalid config override"):
        config_loader.get_config("database", "connection", "host")


def test_missing_key_and_default(config_file: Path) -> None:
    with pytest.raises(KeyError):
        config_loader.get_config("database", "connection", "nope")
    assert config_loader.get_config_or("database", "pool", "max_size", 7) == 7


def test_missing_explicit_file_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(config_loader.CONFIG_FILE_ENV, str(tmp_path / "absent.toml"))
    config_loader.reset_config_cache()
    try:
        with pytest.raises(FileNotFoundError):
            config_loader.get_config("database", "connection", "host")
    finally:
        config_loader.reset_config_cache()


def test_repo_env_toml_found_outside_repo_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(config_loader.CONFIG_FILE_ENV, raising=False)
    monkeypatch.chdir(tmp_path)
    config_loader.reset_config_cache()
    try:
        assert config_loader.get_config("kafka", "topics", "stock_trades")
    finally:
        config_loader.reset_config_cache()
