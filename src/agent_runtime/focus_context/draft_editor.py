"""Transactional, block-level edits against an immutable snapshot."""
from __future__ import annotations
from copy import deepcopy
from dataclasses import replace
import re
import uuid
from typing import Any
from .models import Patch, Snapshot, Unit, Block
from .unit_slicer import unit_hash, output_text
from .protocol_check import check_messages
from agent_runtime.conversation_message.message.models import TextPart, ThinkingPart, ToolUsePart, AssistantMessage
from agent_runtime.conversation_message.message.context_token_estimator import estimate_message_tokens

class DraftEditor:
    def __init__(self, snapshot: Snapshot, job_id: str) -> None:
        self.snapshot = snapshot
        self.job_id = job_id
        self.operations: dict[str, tuple[str, Any]] = {}
        self.digest: str | None = None
        self.committed: Patch | None = None
        self.rounds = 0
        self._units = {f'm{i}': u for i, u in enumerate(snapshot.units, 1)}
        self._blocks = {b.label: (u, b) for u in snapshot.units for b in u.blocks}

    def _unit(self, label: str) -> Unit:
        try:
            return self._units[label.split('.')[0]]
        except KeyError as exc:
            raise ValueError(f'Unknown unit: {label}') from exc

    def _block(self, label: str, *, single_call: bool = False) -> tuple[Unit, Block]:
        if single_call and '.' not in label:
            unit = self._unit(label)
            calls = [b for b in unit.blocks if b.kind == 'call']
            if len(calls) != 1:
                raise ValueError('Use an explicit call block when a unit has multiple calls')
            label = calls[0].label
        try:
            return self._blocks[label]
        except KeyError as exc:
            raise ValueError(f'Unknown block: {label}') from exc

    def _can_remove(self, unit: Unit, block: Block | None) -> None:
        if unit.kind == 'user':
            raise ValueError('User messages are locked')
        if block is None:
            if unit.unit_id in self.snapshot.anchored_unit_ids:
                raise ValueError('Identity boundary messages cannot be dropped')
            for item in unit.blocks:
                self._can_remove(unit, item)
        elif block.kind == 'call':
            call = unit.messages[0].content[block.part_index]
            if block.retention != 'free' or call.name == 'resolve':
                raise ValueError(f'{block.label}: {call.name} cannot be removed ({block.retention})')

    def _editable_call(self, label: str) -> tuple[Unit, Block, str]:
        unit, block = self._block(label, single_call=True)
        if block.kind != 'call' or block.retention == 'locked':
            raise ValueError('Only free/call_locked tool results can be edited')
        call = unit.messages[0].content[block.part_index]
        if call.name == 'resolve':
            raise ValueError('Use write_digest for resolve results')
        if block.result_index is None or len(unit.messages) != 2:
            raise ValueError('Missing tool result')
        text = output_text(unit.messages[1].results[block.result_index].output)
        if text is None:
            raise ValueError('Non-text results cannot be excerpted or rewritten')
        return unit, block, text

    def _install(self, operations: dict[str, tuple[str, Any]], digest: str | None) -> dict[str, Any]:
        # Validate the entire proposed draft before changing a single operation.
        rebuilt = self._rebuild_all(operations, digest)
        self.operations, self.digest = operations, digest
        before = sum(estimate_message_tokens(m) for u in self.snapshot.units for m in u.messages)
        after = sum(estimate_message_tokens(m) for value in rebuilt.values() if value for m in value)
        return {'units': {key: 'drop' if value is None else 'replace' if unit_hash(value) != self.snapshot.unit_hashes[key] else 'keep' for key, value in rebuilt.items()}, 'saved_tokens': before-after, 'remaining_requests': max(0, 30-self.rounds)}

    def remove(self, ids: list[str]) -> dict[str, Any]:
        operations = dict(self.operations)
        for label in ids:
            unit = self._unit(label)
            block = self._block(label)[1] if '.' in label else None
            self._can_remove(unit, block)
            operations[label] = ('remove', None)
        result = self._install(operations, self.digest)
        if any(b.referenced and (b.label in ids or b.label.split('.')[0] in ids) for u in self.snapshot.units for b in u.blocks):
            result['warning'] = 'Removed referenced content; retain useful facts in the digest.'
        return result

    def excerpt(self, label: str, ranges: list[list[int]]) -> dict[str, Any]:
        _, block, text = self._editable_call(label)
        lines = text.splitlines()
        selected: list[tuple[int, int]] = []
        for pair in ranges:
            if len(pair) != 2 or any(isinstance(x, bool) or not isinstance(x, int) for x in pair):
                raise ValueError('Each line range must be [start, end]')
            a, b = pair
            if a < 1 or b < a or b > len(lines):
                raise ValueError('Line range out of bounds')
            selected.append((a, b))
        if not selected:
            raise ValueError('At least one range is required')
        merged: list[list[int]] = []
        for a, b in sorted(selected):
            if merged and a <= merged[-1][1]+1:
                merged[-1][1] = max(merged[-1][1], b)
            else:
                merged.append([a, b])
        pieces = [f'[截取 {sum(b-a+1 for a,b in merged)}/{len(lines)} 行]']
        previous = 0
        for a, b in merged:
            if a > previous+1:
                pieces.append(f'…（省略 {a-previous-1} 行）…')
            pieces.extend(lines[a-1:b])
            previous = b
        operations = dict(self.operations)
        operations[block.label] = ('replace', '\n'.join(pieces))
        result = self._install(operations, self.digest)
        if block.referenced:
            result['warning'] = 'This result is referenced later; retain the needed lines.'
        return result

    def replace_result(self, label: str, text: str) -> dict[str, Any]:
        _, block, original = self._editable_call(label)
        if not text.strip() or len(text) >= len(original):
            raise ValueError('Replacement must be nonempty and shorter than the original')
        # 是否捧造了路径、数字、标识符属于语义判断，由内脑提示词约束 LLM 自行把控；
        # 程序只做可确定的结构校验（非空、比原文短）。
        operations = dict(self.operations)
        operations[block.label] = ('replace', '[已压缩] ' + text)
        return self._install(operations, self.digest)

    def write_digest(self, digest: str) -> dict[str, Any]:
        if not digest.strip():
            raise ValueError('Digest must not be empty')
        return self._install(dict(self.operations), digest.strip())

    def undo(self, ids: list[str]) -> dict[str, Any]:
        operations = dict(self.operations)
        digest = self.digest
        for label in ids:
            unit = self._unit(label)
            if '.' in label:
                self._block(label)
            for key in list(operations):
                if key == label or ('.' not in label and key.startswith(label+'.')):
                    del operations[key]
            blocks = [self._blocks[label][1]] if '.' in label else unit.blocks
            if any(b.kind == 'call' and unit.messages[0].content[b.part_index].name == 'resolve' for b in blocks):
                digest = None
        return self._install(operations, digest)

    def _rebuild_all(self, operations: dict[str, tuple[str, Any]], digest: str | None) -> dict[str, tuple | None]:
        result = {}
        for label, unit in self._units.items():
            messages = list(unit.messages)
            outputs = list(messages[1].results) if len(messages) > 1 else []
            if operations.get(label, (None,))[0] == 'remove':
                messages = []
            elif unit.kind != 'user':
                by_index = {b.part_index: b for b in unit.blocks}
                content, dropped_results = [], set()
                for index, part in enumerate(messages[0].content):
                    if isinstance(part, ThinkingPart):
                        continue
                    block = by_index.get(index)
                    operation = operations.get(block.label) if block else None
                    if operation and operation[0] == 'remove':
                        if block.result_index is not None:
                            dropped_results.add(block.result_index)
                        continue
                    if block and block.kind == 'call' and block.result_index is not None:
                        output = outputs[block.result_index]
                        if operation and operation[0] == 'replace':
                            output = replace(output, output=(TextPart(operation[1]),))
                        if part.name == 'resolve' and digest is not None:
                            original = output_text(output.output)
                            if original is None:
                                raise ValueError('resolve result is not textual')
                            output = replace(output, output=(TextPart(original + '\n' + digest),))
                        outputs[block.result_index] = output
                    content.append(part)
                if (unit.kind == 'round' and not any(isinstance(p, ToolUsePart) for p in content)) or not content:
                    messages = []
                else:
                    content = tuple(content)
                    if content != messages[0].content:
                        messages[0] = _changed_message(messages[0], self.job_id, content=content, raw=None)
                    if len(messages) > 1:
                        results = tuple(p for j,p in enumerate(outputs) if j not in dropped_results)
                        if results != messages[1].results:
                            messages[1] = _changed_message(messages[1], self.job_id, results=results)
            if not messages and unit.unit_id in self.snapshot.anchored_unit_ids:
                raise ValueError('Identity boundary messages cannot be dropped')
            errors = check_messages(messages) if messages else []
            if errors:
                raise ValueError('; '.join(errors))
            result[unit.unit_id] = tuple(messages) if messages else None
        return result

    def commit(self) -> Patch:
        if self.committed is not None:
            return self.committed
        if not self.digest:
            raise ValueError('Call write_digest before commit')
        rebuilt = self._rebuild_all(self.operations, self.digest)
        changes = {key: value for key, value in rebuilt.items() if value is None or unit_hash(value) != self.snapshot.unit_hashes[key]}
        if not any(u.unit_id == self.snapshot.problem.resolve_message_id for u in self.snapshot.units):
            raise ValueError('Snapshot is missing its resolve unit')
        self.committed = Patch(
            'patch_' + uuid.uuid4().hex, self.job_id, self.snapshot.problem.problem_id,
            changes, dict(self.snapshot.unit_hashes), {key: unit_hash(value) if value is not None else 'drop' for key, value in changes.items()},
            sum(estimate_message_tokens(m) for u in self.snapshot.units for m in u.messages),
            sum(estimate_message_tokens(m) for value in rebuilt.values() if value for m in value),
            {old.message_id: new.message_id
             for unit in self.snapshot.units for old, new in zip(unit.messages, rebuilt[unit.unit_id] or ())
             if old.message_id != new.message_id},
        )
        return self.committed

def _changed_message(message, job_id, **changes):
    # Stable within a draft, new identity relative to the immutable original.
    candidate = replace(message, **changes)
    digest = unit_hash((candidate,))
    return replace(candidate, message_id='msg_' + uuid.uuid5(uuid.NAMESPACE_URL, job_id + ':' + message.message_id + ':' + digest).hex)
