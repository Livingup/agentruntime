# -*- coding: utf-8 -*-
"""局域网访问开关的领域模型与取值约定。

该开关属于 machine_local_config：只由本机主配置 YAML 表达，不进云端共享配置。
"""
from __future__ import annotations

from dataclasses import dataclass

# 关闭时写入的监听地址：只允许运行 Runtime 的本机访问。
LAN_ACCESS_DISABLED_HOST = "127.0.0.1"

# 开启时写入的监听地址：监听全部网卡，允许同一局域网内的手机等设备访问。
LAN_ACCESS_ENABLED_HOST = "0.0.0.0"

# 开关承载在运行时主配置的哪个段与哪个键上。
LAN_ACCESS_SECTION = "agent_runtime_service"
LAN_ACCESS_HOST_KEY = "service_host"
LAN_ACCESS_PORT_KEY = "service_port"


@dataclass(frozen=True, slots=True)
class LanAccessSettings:
    """局域网访问开关快照。

    configured_host 是主配置 YAML 上的待生效监听地址，active_host 是当前进程
    真正绑定的地址；两者规范化后不一致即代表需要重启 Runtime 才生效。
    """

    enabled: bool
    configured_host: str
    configured_host_token: str
    active_host: str
    service_port: int
    config_path: str
    restart_required: bool
    updated_at: str | None = None
