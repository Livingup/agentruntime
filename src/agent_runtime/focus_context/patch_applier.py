"""Pure, all-or-nothing unit replacement and crash-safe patch reconciliation."""
from __future__ import annotations
from copy import deepcopy
from dataclasses import dataclass, replace
from .models import FocusState, Patch
from .unit_slicer import slice_units, unit_hash, problem_units_until_resolve
from .protocol_check import check_messages

@dataclass
class ApplyResult:
    messages: list
    state: FocusState
    applied: list[Patch]
    failed: list[tuple[Patch, str]]

def apply(messages, patches, state: FocusState, anchored_message_ids=()) -> ApplyResult:
    current = list(messages)
    applied, failed = [], []
    for patch in patches:
        if patch.patch_id in state.applied_patches:
            applied.append(patch)
            continue
        present = {message.message_id for message in current}
        recovered_ids = {old: new for old, new in patch.message_id_map.items()
                         if old not in present and new in present}
        check_state = _remap_state(state, recovered_ids)
        units = slice_units(current, check_state.problems, check_state.inherited_until_message_id)
        by_id = {u.unit_id: u for u in units}
        original = all(key in by_id and unit_hash(by_id[key].messages) == value for key, value in patch.unit_hashes.items())
        replacement_ids = {key: value[0].message_id for key, value in patch.units.items() if value}
        finished = all(
            (key not in by_id if patch.result_hashes.get(key) == 'drop' else replacement_ids.get(key, key) in by_id and unit_hash(by_id[replacement_ids.get(key, key)].messages) == patch.result_hashes.get(key, value))
            for key, value in patch.unit_hashes.items()
        )
        problem = next((p for p in state.problems if p.problem_id == patch.problem_id), None)
        error = None
        if not problem or problem.state != 'closed':
            error = 'Problem is not closed'
        elif not original and not finished:
            error = 'Patch content hashes no longer match'
        if error is None:
            try:
                present_ids = {u.unit_id for u in problem_units_until_resolve(units, patch.problem_id)}
                expected_ids = set(patch.unit_hashes)
                if finished:
                    expected_ids -= {key for key, value in patch.result_hashes.items() if value == 'drop'}
                    expected_ids = {replacement_ids.get(key, key) for key in expected_ids}
                if present_ids != expected_ids:
                    error = 'Problem unit set changed after snapshot'
            except ValueError as exc:
                error = str(exc)
        if error is None and finished:
            state = check_state
        if error is None and not finished:
            last_assistant = next((m.message_id for m in reversed(current) if m.TYPE == 'assistant'), None)
            if any(m.message_id == last_assistant for key in patch.unit_hashes for m in by_id[key].messages):
                continue
            if any(value is None and any(m.message_id in anchored_message_ids for m in by_id[key].messages) for key, value in patch.units.items()):
                error = 'Patch would delete a identity boundary'
            else:
                rewritten = []
                for unit in units:
                    value = patch.units.get(unit.unit_id, unit.messages)
                    if value is not None:
                        rewritten.append(replace(unit, messages=tuple(deepcopy(value))))
                # Only descendants already applied when the parent closed may move.
                positions = {m.message_id: i for i,m in enumerate(current)}
                parent_end = positions.get(problem.resolve_message_id, -1)
                descendants = set()
                frontier = {problem.problem_id}
                while frontier:
                    children = {p.problem_id for p in state.problems if p.parent_id in frontier and p.compaction == 'applied' and positions.get(p.resolve_message_id, len(current)) < parent_end}
                    descendants.update(children)
                    frontier = children
                moved_ids = {u.unit_id for pid in descendants for u in problem_units_until_resolve(rewritten, pid)}
                moved = [u for u in rewritten if u.unit_id in moved_ids]
                remaining = [u for u in rewritten if u.unit_id not in moved_ids]
                insertion = next((i+1 for i,u in enumerate(remaining) if u.unit_id == problem.resolve_message_id), None)
                if moved and insertion is not None:
                    remaining[insertion:insertion] = moved
                candidate = [m for unit in remaining for m in unit.messages]
                errors = check_messages(candidate)
                if errors:
                    error = '; '.join(errors)
                else:
                    current = candidate
                    state = _remap_state(state, patch.message_id_map)
        if error:
            failed.append((patch, error))
            state = replace(state, problems=tuple(replace(p, compaction='failed', error=error) if p.problem_id == patch.problem_id else p for p in state.problems))
        else:
            state = replace(state, applied_patches=(*state.applied_patches, patch.patch_id), session_version=state.session_version+1, problems=tuple(replace(p, compaction='applied', tokens_before=patch.tokens_before, tokens_after=patch.tokens_after, error=None) if p.problem_id == patch.problem_id else p for p in state.problems))
            applied.append(patch)
    return ApplyResult(current, state, applied, failed)


def _remap_state(state, identities):
    return replace(state,
        inherited_until_message_id=identities.get(state.inherited_until_message_id, state.inherited_until_message_id),
        problems=tuple(replace(problem,
            focus_message_id=identities.get(problem.focus_message_id, problem.focus_message_id),
            resolve_message_id=identities.get(problem.resolve_message_id, problem.resolve_message_id))
            for problem in state.problems))
