from __future__ import annotations
import hashlib
from pathlib import Path
from agent_runtime.file_tools.file_edit_tools import FileModifyRequest, file_modify
from agent_runtime.file_tools.file_tools import TextSearchRequest, text_search
from agent_runtime.terminal.terminal import TerminalInstance
from agent_runtime.terminal.terminal_command import TerminalCommand
from agent_runtime.terminal.terminal_output import TerminalOutputChunk
from agent_runtime.terminal.terminal_service import _build_read_result, _detect_awaiting_input_suspect
from agent_runtime.tool.tool_execution_models import ToolRuntimeContext


def _modify_request(root: Path, edits: list[dict], expected: str | None = None) -> FileModifyRequest:
    return FileModifyRequest(problem_id="P1", project_root=str(root), file_path="sample.txt", edits=edits, expected_content_sha256=expected)


def test_multi_edit_uses_original_snapshot_line_numbers_without_manual_offset(tmp_path: Path) -> None:
    target = tmp_path / "sample.txt"
    target.write_text("line1\nold_a\nline3\nline4\nold_b\nline6\n", encoding="utf-8")
    # 两处编辑都直接填写修改前的原始行号；前一处插入了额外行，无需调用方手工计算后续偏移。
    result = file_modify(
        _modify_request(tmp_path, [
            {"feature_desc": "修改第2行并插入1行", "start_line": 2, "search_lines": ["old_a"], "replace_lines": ["new_a1", "new_a2"]},
            {"feature_desc": "按修改前第5行修改old_b", "start_line": 5, "search_lines": ["old_b"], "replace_lines": ["new_b"]},
        ]),
        ToolRuntimeContext(),
    )
    assert result.success is True
    assert target.read_text(encoding="utf-8") == "line1\nnew_a1\nnew_a2\nline3\nline4\nnew_b\nline6\n"


def test_start_line_disambiguates_repeated_blocks(tmp_path: Path) -> None:
    target = tmp_path / "sample.txt"
    target.write_text("def run_case():\n    pass\n\ndef other():\n    pass\n", encoding="utf-8")
    result = file_modify(
        _modify_request(tmp_path, [{"feature_desc": "消歧第二处pass", "start_line": 5, "search_lines": ["    pass"], "replace_lines": ["    return 42"]}]),
        ToolRuntimeContext(),
    )
    assert result.success is True
    assert target.read_text(encoding="utf-8") == "def run_case():\n    pass\n\ndef other():\n    return 42\n"


def test_ambiguous_without_hint_returns_candidate_contexts(tmp_path: Path) -> None:
    target = tmp_path / "sample.txt"
    target.write_text("a\nrepeat\nb\nc\nrepeat\nd\n", encoding="utf-8")
    result = file_modify(
        _modify_request(tmp_path, [{"feature_desc": "重复块", "search_lines": ["repeat"], "replace_lines": ["x"]}]),
        ToolRuntimeContext(),
    )
    assert result.success is False
    assert result.error_code == "SearchBlockNotUnique"
    assert result.output["matched_start_lines"] == [2, 5]
    assert result.output["current_content_sha256"] == hashlib.sha256(target.read_bytes()).hexdigest()
    assert len(result.output["candidate_contexts"]) == 2


def test_not_found_returns_closest_candidates_and_latest_sha(tmp_path: Path) -> None:
    target = tmp_path / "sample.txt"
    target.write_text("alpha\nactual_code_here\nomega\n", encoding="utf-8")
    result = file_modify(
        _modify_request(tmp_path, [{"feature_desc": "不存在的旧代码", "start_line": 2, "search_lines": ["expected_code"], "replace_lines": ["x"]}]),
        ToolRuntimeContext(),
    )
    assert result.success is False
    assert result.error_code == "SearchBlockNotFound"
    assert result.output["current_content_sha256"] == hashlib.sha256(target.read_bytes()).hexdigest()
    assert result.output["total_lines"] == 3
    assert result.output["hint_window"]["lines"]


def test_overlapping_edits_rejected_without_modifying_file(tmp_path: Path) -> None:
    target = tmp_path / "sample.txt"
    original = "a\nb\nc\nd\n"
    target.write_text(original, encoding="utf-8")
    result = file_modify(
        _modify_request(tmp_path, [
            {"feature_desc": "块1", "search_lines": ["a", "b"], "replace_lines": ["x"]},
            {"feature_desc": "块2重叠", "search_lines": ["b", "c"], "replace_lines": ["y"]},
        ]),
        ToolRuntimeContext(),
    )
    assert result.success is False
    assert result.error_code == "OverlappingEditBlocks"
    assert target.read_text(encoding="utf-8") == original


def test_text_search_context_lines_and_visibility_barrier(tmp_path: Path) -> None:
    target = tmp_path / "context.txt"
    target.write_text("l1\nl2\nneedle\nl4\nl5\n", encoding="utf-8")
    result = text_search(TextSearchRequest(problem_id="P1", search_root=str(target), query="needle", context_lines=2))
    assert result.success is True
    match = result.output["matches"][0]
    assert [item["line_number"] for item in match["context_before"]] == [1, 2]
    assert [item["line_number"] for item in match["context_after"]] == [4, 5]


def test_terminal_prompt_detection_and_early_wakeup() -> None:
    assert _detect_awaiting_input_suspect("Deploy? [y/N]:", read_wait_rounds=1) is True
    assert _detect_awaiting_input_suspect("Password:", read_wait_rounds=1) is True
    assert _detect_awaiting_input_suspect("normal output line", read_wait_rounds=1) is False
    assert _detect_awaiting_input_suspect("Deploy? [y/N]:", read_wait_rounds=0) is False
    command = TerminalCommand(command_id="c1", terminal_id="t1", command_line="x", actual_cwd="D:/", shell="powershell")
    chunk = TerminalOutputChunk(terminal_id="t1", command_id="c1", chunk_index=0, byte_offset=0, stream="stdout", chunk="Continue? [y/N]: ")
    result = _build_read_result(terminal_id="t1", command_id="c1", command=command, status="running", chunks=[chunk], text=chunk.chunk, limit_chars=12000, has_more=False, read_wait_rounds=1)
    assert result.awaiting_input_suspect is True
    assert result.active_line_tail == "Continue? [y/N]:"
    assert result.command_status == "accepted"
    assert result.command_finished is False
