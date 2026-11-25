"""Terminal package. Importing its protocol core must not compose the Agent host."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agent_runtime.terminal.north_gateway.terminal_contracts import TerminalGateway
    from agent_runtime.terminal.terminal_factory import TerminalFactory

__all__ = ["TerminalFactory", "TerminalGateway"]


def __getattr__(name: str):
    if name == "TerminalFactory":
        from agent_runtime.terminal.terminal_factory import TerminalFactory

        return TerminalFactory
    if name == "TerminalGateway":
        from agent_runtime.terminal.north_gateway.terminal_contracts import TerminalGateway

        return TerminalGateway
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
