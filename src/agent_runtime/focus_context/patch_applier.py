"""Pure, all-or-nothing unit replacement and crash-safe patch reconciliation."""
from __future__ import annotations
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


def _unit_matches_finished(
    key: str,
    orig_hash: str,
    patch: Patch,
    by_id: dict,
    replacement_ids: dict[str, str],
) -> bool:
    expected_hash = patch.result_hashes.get(key, orig_hash)
    if expected_hash == 'drop':
        return key not in by_id
    rep_key = replacement_ids.get(key, key)
    if rep_key not in by_id:
        return False
    if unit_hash(by_id[rep_key].messages) == expected_hash:
        return True
    # Check if this unit had a T1 CompactionMessage appended right after it
    if patch.compaction_message_id and patch.compaction_message_id in by_id:
        combined = (*by_id[rep_key].messages, *by_id[patch.compaction_message_id].messages)
        if unit_hash(combined) == expected_hash:
            return True
    return False


def apply(
    messages,
    patches,
    state: FocusState,
    anchored_message_ids=(),
    *,
    allow_last_assistant: bool = False,
) -> ApplyResult:
    patches = tuple(patches)
    if not patches or all(p.patch_id in state.applied_patches for p in patches):
        return ApplyResult(messages if isinstance(messages, list) else list(messages), state, list(patches), [])
    current = list(messages)
    applied, failed = [], []
    for patch in patches:
        if patch.patch_id in state.applied_patches:
            applied.append(patch)
            continue
        present = {message.message_id for message in current}
        recovered_ids = {
            old: new
            for old, new in patch.message_id_map.items()
            if old not in present and new in present
        }
        check_state = _remap_state(state, recovered_ids)
        units = slice_units(
            current,
            check_state.problems,
            check_state.inherited_until_message_id,
            check_state.segments,
        )
        by_id = {u.unit_id: u for u in units}
        original = all(
            key in by_id and unit_hash(by_id[key].messages) == value
            for key, value in patch.unit_hashes.items()
        )
        replacement_ids = {
            key: value[0].message_id
            for key, value in patch.units.items()
            if value
        }
        finished = all(
            _unit_matches_finished(key, value, patch, by_id, replacement_ids)
            for key, value in patch.unit_hashes.items()
        )
        problem = next((p for p in state.problems if p.problem_id == patch.problem_id), None)
        segment = next(
            (s for s in state.segments if s.segment_id == patch.segment_id and s.problem_id == patch.problem_id),
            None,
        ) if patch.segment_id else None

        error = None
        if not problem:
            error = 'Problem is not closed'
        elif segment is not None:
            if not segment.resolve_message_id:
                error = 'Problem segment is not closed'
        elif problem.state not in {'closed', 'shelved'}:
            error = 'Problem is not closed'

        if error is None and not original and not finished:
            error = 'Patch content hashes no longer match'

        if error is None:
            try:
                present_units = problem_units_until_resolve(
                    units,
                    patch.problem_id,
                    segment_id=segment.segment_id if segment is not None else None,
                    focus_message_id=segment.focus_message_id if segment is not None else None,
                    resolve_message_id=segment.resolve_message_id if segment is not None else None,
                )
                present_ids = {u.unit_id for u in present_units}
                expected_ids = set(patch.unit_hashes)
                if finished:
                    expected_ids -= {
                        key for key, value in patch.result_hashes.items() if value == 'drop'
                    }
                    expected_ids = {replacement_ids.get(key, key) for key in expected_ids}
                    if patch.compaction_message_id and patch.compaction_message_id in present_ids:
                        expected_ids.add(patch.compaction_message_id)
                if present_ids != expected_ids:
                    error = 'Problem unit set changed after snapshot'
            except ValueError as exc:
                error = str(exc)

        if error is None and finished:
            state = check_state

        if error is None and not finished:
            if not allow_last_assistant:
                last_assistant = next(
                    (m.message_id for m in reversed(current) if m.TYPE == 'assistant'),
                    None,
                )
                if any(
                    m.message_id == last_assistant
                    for key in patch.unit_hashes
                    for m in by_id[key].messages
                ):
                    continue
            if any(
                value is None
                and any(m.message_id in anchored_message_ids for m in by_id[key].messages)
                for key, value in patch.units.items()
            ):
                error = 'Patch would delete a identity boundary'
            else:
                rewritten = []
                for unit in units:
                    value = patch.units.get(unit.unit_id, unit.messages)
                    if value is not None:
                        rewritten.append(replace(unit, messages=tuple(value)))
                # Only descendants already applied when the parent closed may move.
                positions = {m.message_id: i for i, m in enumerate(current)}
                parent_end = positions.get(problem.resolve_message_id, -1)
                descendants = set()
                frontier = {problem.problem_id}
                while frontier:
                    children = {
                        p.problem_id
                        for p in state.problems
                        if p.parent_id in frontier
                        and p.compaction == 'applied'
                        and positions.get(p.resolve_message_id, len(current)) < parent_end
                    }
                    descendants.update(children)
                    frontier = children
                moved_ids = {
                    u.unit_id
                    for pid in descendants
                    for u in problem_units_until_resolve(rewritten, pid)
                }
                moved = [u for u in rewritten if u.unit_id in moved_ids]
                remaining = [u for u in rewritten if u.unit_id not in moved_ids]
                insertion = next(
                    (i + 1 for i, u in enumerate(remaining) if u.unit_id == problem.resolve_message_id),
                    None,
                )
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
            new_segments = tuple(
                replace(s, compaction='failed', error=error)
                if (patch.segment_id and s.segment_id == patch.segment_id)
                or (not patch.segment_id and s.problem_id == patch.problem_id)
                else s
                for s in state.segments
            )
            state = replace(
                state,
                segments=new_segments,
                problems=tuple(
                    replace(p, compaction='failed', error=error)
                    if p.problem_id == patch.problem_id
                    else p
                    for p in state.problems
                ),
            )
        else:
            new_sources = dict(state.compaction_sources)
            if patch.compaction_message_id:
                new_sources[patch.compaction_message_id] = {
                    'tier': 't1',
                    'problem_id': patch.problem_id,
                    'segment_id': patch.segment_id or patch.problem_id,
                    'read_action': patch.read_action,
                    'replaced_read_call_ids': list(patch.replaced_read_call_ids),
                    'replaced_write_call_ids': list(patch.replaced_write_call_ids),
                }
            new_segments = tuple(
                replace(
                    s,
                    compaction='applied',
                    compaction_message_id=patch.compaction_message_id,
                    replaced_read_call_ids=patch.replaced_read_call_ids,
                    replaced_write_call_ids=patch.replaced_write_call_ids,
                    tokens_before=patch.tokens_before,
                    tokens_after=patch.tokens_after,
                    error=None,
                )
                if (patch.segment_id and s.segment_id == patch.segment_id)
                or (not patch.segment_id and s.problem_id == patch.problem_id)
                else s
                for s in state.segments
            )
            state = replace(
                state,
                applied_patches=(*state.applied_patches, patch.patch_id),
                session_version=state.session_version + 1,
                segments=new_segments,
                compaction_sources=new_sources,
                problems=tuple(
                    replace(
                        p,
                        compaction='applied',
                        tokens_before=patch.tokens_before,
                        tokens_after=patch.tokens_after,
                        error=None,
                    )
                    if p.problem_id == patch.problem_id
                    else p
                    for p in state.problems
                ),
            )
            applied.append(patch)
    return ApplyResult(current, state, applied, failed)


def _remap_state(state: FocusState, identities: dict[str, str]) -> FocusState:
    if not identities:
        return state
    return replace(
        state,
        inherited_until_message_id=identities.get(
            state.inherited_until_message_id, state.inherited_until_message_id
        ),
        problems=tuple(
            replace(
                problem,
                focus_message_id=identities.get(problem.focus_message_id, problem.focus_message_id),
                resolve_message_id=identities.get(problem.resolve_message_id, problem.resolve_message_id),
            )
            for problem in state.problems
        ),
        segments=tuple(
            replace(
                seg,
                focus_message_id=identities.get(seg.focus_message_id, seg.focus_message_id),
                resolve_message_id=identities.get(seg.resolve_message_id, seg.resolve_message_id),
            )
            for seg in state.segments
        ),
    )
