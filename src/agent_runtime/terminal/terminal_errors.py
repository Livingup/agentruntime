from __future__ import annotations


class TerminalOutputPersistenceError(RuntimeError):
    """输出日志未能落盘；不改变命令真实退出状态。"""

    error_code = "terminal_output_persistence_failed"

    def __init__(self, terminal_id: str, *, pending_count: int, pending_bytes: int) -> None:
        self.terminal_id = terminal_id
        self.pending_count = pending_count
        self.pending_bytes = pending_bytes
        super().__init__(
            f"终端输出持久化失败: terminal_id={terminal_id} "
            f"pending_count={pending_count} pending_bytes={pending_bytes}",
        )

    def to_metadata(self) -> dict[str, object]:
        return {
            "error_code": self.error_code,
            "terminal_id": self.terminal_id,
            "pending_count": self.pending_count,
            "pending_bytes": self.pending_bytes,
        }


class TerminalCapacityExceededError(RuntimeError):
    """Raised when live terminal quotas reject create/mount."""

    error_code = "terminal_capacity_exceeded"

    def __init__(
        self,
        message: str,
        *,
        scope: str,
        limit: int,
        current: int,
        agent_instance_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.scope = scope
        self.limit = limit
        self.current = current
        self.agent_instance_id = agent_instance_id

    def to_metadata(self) -> dict[str, object]:
        return {
            "error_code": self.error_code,
            "scope": self.scope,
            "limit": self.limit,
            "current": self.current,
            "agent_instance_id": self.agent_instance_id,
        }
