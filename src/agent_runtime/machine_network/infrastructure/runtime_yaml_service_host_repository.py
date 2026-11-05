# -*- coding: utf-8 -*-
"""运行时主配置 YAML 中 agent_runtime_service 段的行级读写。

为什么不整份 yaml.safe_dump 重写：主配置带着大量中文注释与 ${ENV:-default}
占位符，整体重写会把注释全部丢掉、把占位符固化成字面量。这里只精确替换
service_host 一行的值，其余字节原样保留。
"""
from __future__ import annotations

import os
import re
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from agent_runtime.machine_network.lan_access_definition import (
    LAN_ACCESS_HOST_KEY,
    LAN_ACCESS_PORT_KEY,
    LAN_ACCESS_SECTION,
)

_SECTION_HEADER_PATTERN = re.compile(r'^(?P<key>[^\s#][^:]*):\s*(?:#.*)?$')
_KEY_LINE_PATTERN = re.compile(
    r'^(?P<indent>\s+)(?P<key>[A-Za-z0-9_\-]+)\s*:\s*(?P<value>.*?)(?P<suffix>\s*(?:#.*)?)$'
)
_PLACEHOLDER_PATTERN = re.compile(r'^\$\{(?P<key>[A-Za-z_][A-Za-z0-9_]*)(?::-(?P<default>[^}]*))?\}$')


@dataclass(frozen=True, slots=True)
class RuntimeYamlHostEntry:
    """从主配置 YAML 文本中解析出的 service_host / service_port 原始信息。"""

    raw_text: str
    host_token: str
    port_token: str
    host_line_index: int


class RuntimeYamlServiceHostRepository:
    """只读写主配置 service_host 一行的仓储实现。"""

    def __init__(self, config_path_accessor: Callable[[], str]) -> None:
        self._config_path_accessor = config_path_accessor

    def config_path(self) -> Path:
        return Path(self._config_path_accessor()).expanduser()

    def read_entry(self) -> RuntimeYamlHostEntry:
        path = self.config_path()
        raw_text = path.read_text(encoding='utf-8')
        lines = raw_text.splitlines(keepends=True)
        section_span = _locate_section_span(lines, LAN_ACCESS_SECTION, path)
        host_location = _find_key_in_span(lines, section_span, LAN_ACCESS_HOST_KEY, path)
        if host_location is None:
            raise ValueError('主配置缺少 service_host 行，无法读写局域网访问设置。')
        host_line_index, host_match = host_location
        port_location = _find_key_in_span(
            lines, section_span, LAN_ACCESS_PORT_KEY, path, required=False,
        )
        port_match = port_location[1] if port_location is not None else None
        return RuntimeYamlHostEntry(
            raw_text=raw_text,
            host_token=host_match.group('value').strip(),
            port_token=port_match.group('value').strip() if port_match is not None else '',
            host_line_index=host_line_index,
        )

    def write_host(self, host: str) -> RuntimeYamlHostEntry:
        entry = self.read_entry()
        lines = entry.raw_text.splitlines(keepends=True)
        line = lines[entry.host_line_index]
        match = _KEY_LINE_PATTERN.match(line.rstrip('\r\n'))
        if match is None:
            raise ValueError('主配置中的 service_host 行无法解析，请检查 YAML 格式。')
        new_token = _build_host_token(entry.host_token, host)
        value_start = match.start('value')
        value_end = match.end('value')
        lines[entry.host_line_index] = f'{line[:value_start]}{new_token}{line[value_end:]}'
        _atomic_write_text(self.config_path(), ''.join(lines))
        return self.read_entry()


def resolve_service_host_token(token: str) -> str:
    """把 YAML 上的原始值解析成实际监听地址（支持 ${ENV:-default} 占位）。"""
    value = _strip_quotes(token.strip())
    placeholder = _PLACEHOLDER_PATTERN.match(value)
    if placeholder is None:
        return value
    env_value = os.environ.get(placeholder.group('key'))
    if env_value is not None and env_value.strip():
        return env_value.strip()
    return (placeholder.group('default') or '').strip()


def resolve_service_port_token(token: str) -> int | None:
    """解析 service_port 原始值；无法解析时返回 None 交由调用方回退。"""
    text = resolve_service_host_token(token)
    try:
        port = int(text)
    except (TypeError, ValueError):
        return None
    return port if 0 < port <= 65535 else None


def read_updated_at(path: Path) -> str | None:
    """主配置文件的最近修改时间，供设置页展示保存时刻。"""
    try:
        return datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc).isoformat()
    except OSError:
        return None


def _build_host_token(original_token: str, host: str) -> str:
    token = original_token.strip()
    placeholder = _PLACEHOLDER_PATTERN.match(_strip_quotes(token))
    if placeholder is not None:
        env_key = placeholder.group('key')
        if placeholder.group('default') is None:
            raise ValueError(
                f'service_host 当前由环境变量 {env_key} 直接决定，设置页无法覆盖它；'
                '请修改该环境变量后重启 Runtime。'
            )
        return '${{{}:-{}}}'.format(env_key, host)
    if len(token) >= 2 and token[0] == token[-1] and token[0] in ("'", '\"'):
        return token[0] + host + token[-1]
    return host


def _locate_section_span(lines: list[str], section: str, path: Path) -> tuple[int, int]:
    start: int | None = None
    for index, raw_line in enumerate(lines):
        line = raw_line.rstrip('\r\n')
        stripped = line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        if line[:1].isspace():
            continue
        match = _SECTION_HEADER_PATTERN.match(line)
        if match is None:
            continue
        if start is None:
            if match.group('key').strip() == section:
                start = index
            continue
        return (start, index)
    if start is None:
        raise ValueError(
            f'主配置 {path} 缺少 {section} 段，无法读写局域网访问设置。'
        )
    return (start, len(lines))


def _find_key_in_span(
    lines: list[str],
    span: tuple[int, int],
    key: str,
    path: Path,
    *,
    required: bool = True,
) -> tuple[int, re.Match[str]] | None:
    start, end = span
    for index in range(start + 1, end):
        line = lines[index].rstrip('\r\n')
        stripped = line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        match = _KEY_LINE_PATTERN.match(line)
        if match is None or match.group('key') != key:
            continue
        return (index, match)
    if not required:
        return None
    raise ValueError(
        f'主配置 {path} 的 {LAN_ACCESS_SECTION} 段缺少 {key}，无法读写局域网访问设置。'
    )


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(
        prefix=path.name + '.', suffix='.tmp', dir=str(path.parent),
    )
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8', newline='') as handle:
            handle.write(text)
        os.replace(temp_name, path)
    except BaseException:
        Path(temp_name).unlink(missing_ok=True)
        raise


def _strip_quotes(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '\"'):
        return value[1:-1]
    return value
