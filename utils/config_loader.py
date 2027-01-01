"""`env.toml` 설정 로더 (개발 항목 #17).

모든 런타임 설정(PostgreSQL·Kafka·Flink·이상 거래·로깅·생성기)은 저장소 루트의
`env.toml` 한 파일에 모인다. 비밀값(DB 비밀번호 등)을 파일에 남기지 않도록
환경 변수가 같은 키를 덮어쓸 수 있다.

파일 위치 결정 순서:
1. `RTDS_CONFIG_FILE` 환경 변수가 가리키는 경로
2. 현재 작업 디렉터리의 `env.toml`
3. 이 패키지 기준 저장소 루트의 `env.toml` (cwd 와 무관하게 동작)

환경 변수 override 규칙:
    `RTDS__<SECTION>__<SUBSECTION>__<KEY>` (대문자, 구분자는 밑줄 두 개)
    예) `RTDS__DATABASE__CREDENTIALS__PASSWORD=secret`

값의 타입은 env.toml 에 있는 기존 값을 따른다. 기존 값이 숫자·불리언·배열이면
TOML 리터럴로 해석하고(`6543` → int, `false` → bool, `["BUY","SELL"]` → list),
기존 값이 문자열이거나 파일에 없는 키면 문자열 그대로 둔다. 그래서 `123456`
같은 숫자 비밀번호도 문자열로 유지된다(파일에 없는 키의 숫자 변환은 읽는 쪽
pydantic 모델이 맡는다).
"""

import os
import tomllib
from pathlib import Path
from typing import Any

CONFIG_FILE_ENV = "RTDS_CONFIG_FILE"
ENV_OVERRIDE_PREFIX = "RTDS__"
_ENV_SEPARATOR = "__"

_REPO_ROOT = Path(__file__).resolve().parent.parent

_config: dict[str, Any] | None = None


def _resolve_config_path() -> Path:
    explicit = os.environ.get(CONFIG_FILE_ENV)
    if explicit:
        path = Path(explicit)
        if not path.exists():
            raise FileNotFoundError(
                f"Configuration file not found: {path} (from {CONFIG_FILE_ENV})"
            )
        return path

    for candidate in (Path.cwd() / "env.toml", _REPO_ROOT / "env.toml"):
        if candidate.exists():
            return candidate

    raise FileNotFoundError(
        "Configuration file not found: env.toml "
        f"(searched {Path.cwd()} and {_REPO_ROOT}; set {CONFIG_FILE_ENV})"
    )


def _parse_env_value(raw: str, current: Any) -> Any:
    """환경 변수 문자열을 기존 값의 타입에 맞춰 해석한다."""
    if current is None or isinstance(current, str):
        return raw
    try:
        return tomllib.loads(f"value = {raw}")["value"]
    except tomllib.TOMLDecodeError:
        return raw


def _apply_env_overrides(config: dict[str, Any], environ: dict[str, str]) -> None:
    for name, raw in environ.items():
        if not name.startswith(ENV_OVERRIDE_PREFIX):
            continue
        parts = name[len(ENV_OVERRIDE_PREFIX) :].lower().split(_ENV_SEPARATOR)
        if len(parts) != 3 or not all(parts):
            # 3단 키(section.subsection.key)만 지원한다. 오타로 override 가
            # 조용히 빠지지 않도록 기동 시점에 바로 실패시킨다.
            raise ValueError(
                f"Invalid config override '{name}': expected "
                f"{ENV_OVERRIDE_PREFIX}<SECTION>__<SUBSECTION>__<KEY>"
            )
        section, subsection, key = parts
        node = config.setdefault(section, {})
        if not isinstance(node, dict):
            raise ValueError(f"Config override '{name}' targets a non-table value")
        sub = node.setdefault(subsection, {})
        if not isinstance(sub, dict):
            raise ValueError(f"Config override '{name}' targets a non-table value")
        sub[key] = _parse_env_value(raw, sub.get(key))


def _load_config() -> dict[str, Any]:
    global _config
    if _config is None:
        path = _resolve_config_path()
        with path.open("rb") as f:
            config = tomllib.load(f)
        _apply_env_overrides(config, dict(os.environ))
        _config = config

    return _config


def reset_config_cache() -> None:
    """캐시된 설정을 비운다(테스트에서 환경 변수를 바꾼 뒤 다시 읽을 때 사용)."""
    global _config
    _config = None


def get_config(section: str, subsection: str, key: str) -> Any:
    config: dict[str, Any] = _load_config()

    try:
        return config[section][subsection][key]
    except (KeyError, TypeError):
        raise KeyError(f"Configuration key '{section}.{subsection}.{key}' not found")


def get_config_or(section: str, subsection: str, key: str, default: Any) -> Any:
    """키가 없으면 `default` 를 돌려준다(선택 설정용)."""
    try:
        return get_config(section, subsection, key)
    except KeyError:
        return default


def get_section(section: str, subsection: str) -> dict[str, Any]:
    """`[section.subsection]` 테이블 전체를 복사본으로 돌려준다."""
    config = _load_config()
    try:
        table = config[section][subsection]
    except (KeyError, TypeError):
        raise KeyError(f"Configuration table '{section}.{subsection}' not found")
    if not isinstance(table, dict):
        raise KeyError(f"Configuration key '{section}.{subsection}' is not a table")
    return dict(table)
