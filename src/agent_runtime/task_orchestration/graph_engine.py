"""Deterministic task graph transition kernel. A Graph is private to one transaction.

Entity values are immutable: a failed command simply discards the working indexes. No
gateway calls, clocks, SQL, file reads or locks belong here.
"""
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import fields, replace
from itertools import islice
import ntpath

from . import models as m


def unique(items):
    return tuple(dict.fromkeys(items))


def required(value, name):
    if value is None or isinstance(value, str) and not value.strip():
        raise ValueError(f'{name} is required')
    return value


def lookup(index, key, name):
    if key not in index:
        raise ValueError(f'Unknown {name}: {key}')
    return index[key]


def paths_overlap(left: m.Ids, right: m.Ids) -> bool:
    def parts(path):
        normalized = ntpath.normcase(ntpath.normpath(path.strip())).replace('\\', '/')
        return normalized.rstrip('/')
    for a in map(parts, left):
        for b in map(parts, right):
            if '.' in (a, b) or a == b or a.startswith(b + '/') or b.startswith(a + '/'):
                return True
    return False


def run_ref(run):
    return m.RunRef(run.assignment_id, run.node_id, run.child_agent_instance_id, run.owner_instance_id)


class Graph:
    def __init__(self, task_id: str, actor: str, now: str, seq: int):
        self.task_id, self.actor, self.now, self.seq = task_id, actor, now, seq
        self.watermark = 0
        self.charter: m.TaskCharter | None = None
        self.tracks: dict[str, m.TaskTrack] = {}
        self.nodes: dict[str, m.Node] = {}
        self.approaches: dict[str, m.Approach] = {}
        self.edges: dict[str, m.Edge] = {}
        self.claims: dict[str, m.Claim] = {}
        self.artifacts: dict[str, m.Artifact] = {}
        self.assignments: dict[str, m.Assignment] = {}
        self.profiles: dict[str, m.WorkerProfile] = {}
        self.counters: dict[str, int] = {}
        self.events: list[m.Event] = []
        self.warnings: list[str] = []
        self.cancelled: list[str] = []
        self.invalidated: list[str] = []
        self.versioned: set[str] = set()

    def allocate(self, prefix):
        number = self.counters.get(prefix, 1)
        self.counters[prefix] = number + 1
        return f'{prefix}{number}'

    def event(self, kind, entity, rationale='', delta=()):
        self.seq += 1
        self.watermark = self.seq
        self.events.append(m.Event(self.seq, self.now, self.actor, kind, entity, tuple(delta), rationale))
        return self.seq

    def apply(self, command: m.Command) -> m.WriteResult:
        previous = {nid: n.status for nid, n in self.nodes.items()}
        if isinstance(command, m.CharterCommand):
            result = self.manage_charter(command)
        elif self.charter is None:
            raise ValueError('Initialize the task charter first')
        elif isinstance(command, m.PlanCommand):
            result = self.mutate_plan(command)
        elif isinstance(command, m.BindCommand):
            result = self.bind(command)
        elif isinstance(command, m.AdjudicateCommand):
            result = self.adjudicate(command)
        else:
            raise TypeError('Unknown orchestration command')
        self.recompute()
        changes = tuple(m.NodeStatusChange(nid, previous.get(nid), n.status) for nid, n in self.nodes.items()
                        if previous.get(nid) != n.status)
        return replace(result, status_changes=changes, newly_ready_node_ids=tuple(c.node_id for c in changes if c.status == 'TODO'),
                       warnings=unique(self.warnings), cancelled_assignment_ids=unique(self.cancelled),
                       invalidated_claim_ids=unique(self.invalidated))

    def track(self, tid: str) -> m.TaskTrack:
        return lookup(self.tracks, tid, 'track')

    def root_nodes(self, track_id: str | None = None) -> tuple[str, ...]:
        return tuple(
            n.node_id for n in sorted(self.nodes.values(), key=lambda item: int(item.node_id[1:]))
            if n.parent_node_id is None and (track_id is None or n.track_id == track_id)
        )

    @staticmethod
    def _validate_guardrails(g: m.Guardrails) -> None:
        if not (1 <= g.max_parallel_runs <= m.MAX_PARALLEL_RUNS and 1 <= g.max_problem_depth <= m.MAX_PROBLEM_DEPTH
                and 1 <= g.max_attempts_before_circuit_break <= m.MAX_ATTEMPTS):
            raise ValueError('Invalid charter guardrails')

    @staticmethod
    def _validate_unique_ids(items, label: str = 'Duplicate charter item id') -> None:
        if len({item.id for item in items}) != len(items):
            raise ValueError(label)

    def _validate_criteria(self, tid: str, items, *, allow_existing_owner_only: bool = True, allow_root_id: str | None = None) -> None:
        self._validate_unique_ids(items)
        existing_elsewhere = {
            item.id: other_tid
            for other_tid, tr in self.tracks.items()
            if other_tid != tid
            for item in tr.acceptance_criteria
        }
        for item in items:
            if item.id in existing_elsewhere:
                raise ValueError(f'Duplicate acceptance criterion id across tracks: {item.id} (exists on {existing_elsewhere[item.id]})')
            if item.owner_node_id is None:
                continue
            if not allow_existing_owner_only and item.owner_node_id != allow_root_id:
                raise ValueError(f'owner_node_id {item.owner_node_id} cannot reference nonexistent node during {tid} creation')
            if allow_existing_owner_only and item.owner_node_id != allow_root_id:
                owner = self.node(item.owner_node_id)
                if owner.track_id != tid:
                    raise ValueError(f'owner_node_id {item.owner_node_id} belongs to {owner.track_id}, not {tid}')

    def manage_charter(self, c):
        old = self.charter
        if c.action not in {'INIT', 'AMEND', 'ADD_TRACK', 'SET_TRACK_STATUS'}:
            raise ValueError('Invalid charter action')
        required(c.rationale, 'rationale')
        if c.action == 'INIT':
            if not c.in_scope or not c.acceptance_criteria:
                raise ValueError('A charter requires an action, scope and acceptance criteria')
            for text in (c.title, c.objective):
                required(text, 'charter text')
            if len(c.title) > m.MAX_CHARTER_TITLE:
                raise ValueError(f'Charter title exceeds {m.MAX_CHARTER_TITLE} characters')
            g = c.guardrails or m.Guardrails()
            self._validate_guardrails(g)
            invs = c.invariants or ()
            global_invs = c.global_invariants or ()
            self._validate_unique_ids(invs)
            self._validate_unique_ids(global_invs)
            self._validate_unique_ids(c.acceptance_criteria)
            if old:
                self.warnings.append('Charter exists; use AMEND or ADD_TRACK to change it (no changes applied)')
                return m.WriteResult(version=old.version, track_id='T1', node_ids=self.root_nodes('T1') or ('P1',))
            tid = self.allocate('T')
            root = self.allocate('P')
            for item in c.acceptance_criteria:
                if item.owner_node_id not in (None, root):
                    raise ValueError(f'Unknown owner_node_id on INIT: {item.owner_node_id}')
            criteria = tuple(replace(i, status='UNMET', evidence_claim_ids=(), track_id=tid) for i in c.acceptance_criteria)
            self.tracks[tid] = m.TaskTrack(tid, c.title, c.objective, c.in_scope, c.out_of_scope or (), invs, criteria,
                                           'ACTIVE', '', 1, self.now, self.now)
            self.charter = m.TaskCharter(self.task_id, 1, c.title, c.objective, c.in_scope, c.out_of_scope or (),
                                         invs, criteria, g, self.now, self.now, global_invariants=global_invs)
            self.nodes[root] = m.Node(root, None, None, 0, (), 'GOAL', c.objective, '', '', (), (), 100,
                                      'TODO', self.now, self.now, track_id=tid)
            self.new_approach(root, 'Default approach', 'ALL_CHILDREN')
            self.event('CHARTER_INIT', root, c.rationale, (tid,))
            return m.WriteResult(version=1, track_id=tid, node_ids=(root,))

        if not old:
            raise ValueError('Initialize the task charter first')

        if c.action == 'ADD_TRACK':
            if not c.in_scope or not c.acceptance_criteria:
                raise ValueError('ADD_TRACK requires in_scope and acceptance_criteria')
            title = required(c.title, 'title')
            objective = required(c.objective, 'objective')
            if len(title) > m.MAX_CHARTER_TITLE:
                raise ValueError(f'Charter title exceeds {m.MAX_CHARTER_TITLE} characters')
            invs = c.invariants or ()
            self._validate_unique_ids(invs)
            if c.global_invariants is not None:
                self._validate_unique_ids(c.global_invariants)
            tid = self.allocate('T')
            self._validate_criteria(tid, c.acceptance_criteria, allow_existing_owner_only=False)
            criteria = tuple(replace(i, status='UNMET', evidence_claim_ids=(), track_id=tid) for i in c.acceptance_criteria)
            self.tracks[tid] = m.TaskTrack(tid, title, objective, c.in_scope, c.out_of_scope or (), invs, criteria,
                                           'ACTIVE', '', 1, self.now, self.now)
            global_invs = c.global_invariants if c.global_invariants is not None else old.global_invariants
            self.charter = replace(old, version=old.version + 1, global_invariants=global_invs, updated_at=self.now)
            created: m.Ids = ()
            if c.create_initial_root:
                root = self.allocate('P')
                self.nodes[root] = m.Node(root, None, None, 0, (), 'GOAL', objective, '', '', (), (), 100,
                                          'TODO', self.now, self.now, track_id=tid)
                self.new_approach(root, 'Default approach', 'ALL_CHILDREN')
                self.versioned.add(root)
                created = (root,)
            self.event('TRACK_ADDED', tid, c.rationale, created)
            return m.WriteResult(version=self.charter.version, track_id=tid, node_ids=created)

        if c.action == 'SET_TRACK_STATUS':
            tid = required(c.track_id, 'track_id')
            status = required(c.track_status, 'track_status')
            tr = self.track(tid)
            if status == 'ACCEPTED':
                unmet = [i.id for i in tr.acceptance_criteria if i.status != 'MET']
                if unmet:
                    self.warnings.append(f'Track {tid} accepted with unmet criteria: {", ".join(unmet)}')
                unfinished = [n.node_id for n in self.nodes.values() if n.track_id == tid and n.status not in m.TERMINAL]
                if unfinished:
                    self.warnings.append(f'Track {tid} accepted with unfinished nodes: {", ".join(unfinished[:8])}')
                live_runs = [r.assignment_id for r in self.running() if self.node(r.node_id).track_id == tid]
                if live_runs:
                    self.warnings.append(f'Track {tid} accepted with running assignments: {", ".join(live_runs)}')
            elif status == 'ABANDONED':
                for root_id in self.root_nodes(tid):
                    if self.node(root_id).status not in m.RETIRED:
                        self.abandon(root_id, c.rationale)
            self.tracks[tid] = replace(tr, status=status, status_reason=c.rationale, version=tr.version + 1, updated_at=self.now)
            self.charter = replace(old, version=old.version + 1, updated_at=self.now)
            self.event(f'TRACK_STATUS_{status}', tid, c.rationale)
            return m.WriteResult(version=self.charter.version, track_id=tid, node_ids=self.root_nodes(tid))

        # AMEND
        if not any(v is not None for v in (c.title, c.objective, c.in_scope, c.out_of_scope, c.invariants,
                                           c.acceptance_criteria, c.guardrails, c.global_invariants)):
            raise ValueError('AMEND requires at least one updated field')
        tid = c.track_id or 'T1'
        old_track = self.track(tid)
        title = required(c.title, 'title') if c.title is not None else old_track.title
        if len(title) > m.MAX_CHARTER_TITLE:
            raise ValueError(f'Charter title exceeds {m.MAX_CHARTER_TITLE} characters')
        objective = required(c.objective, 'objective') if c.objective is not None else old_track.objective
        in_scope = c.in_scope if c.in_scope is not None else old_track.in_scope
        if not in_scope:
            raise ValueError('in_scope cannot be empty')
        out_of_scope = c.out_of_scope if c.out_of_scope is not None else old_track.out_of_scope
        invs = c.invariants if c.invariants is not None else old_track.invariants
        self._validate_unique_ids(invs)
        global_invs = c.global_invariants if c.global_invariants is not None else old.global_invariants
        self._validate_unique_ids(global_invs)
        g = c.guardrails if c.guardrails is not None else old.guardrails
        self._validate_guardrails(g)
        if c.guardrails is not None and (
            len(self.running()) > g.max_parallel_runs or
            any(n.depth > g.max_problem_depth for n in self.nodes.values() if n.status not in m.RETIRED)
        ):
            self.warnings.append('Existing work exceeds the amended guardrails')
        if c.acceptance_criteria is not None:
            if not c.acceptance_criteria:
                raise ValueError('acceptance_criteria cannot be empty')
            self._validate_criteria(tid, c.acceptance_criteria, allow_existing_owner_only=True)
            previous = {i.id: i for i in old_track.acceptance_criteria}
            criteria = tuple(
                replace(i, status=previous[i.id].status, evidence_claim_ids=previous[i.id].evidence_claim_ids, track_id=tid)
                if i.id in previous and i.description == previous[i.id].description
                else replace(i, status='UNMET', evidence_claim_ids=(), track_id=tid)
                for i in c.acceptance_criteria
            )
        else:
            criteria = old_track.acceptance_criteria
        new_track = replace(old_track, title=title, objective=objective, in_scope=in_scope, out_of_scope=out_of_scope,
                            invariants=invs, acceptance_criteria=criteria, version=old_track.version + 1, updated_at=self.now)
        self.tracks[tid] = new_track
        if tid == 'T1':
            self.charter = replace(old, version=old.version + 1, title=title, objective=objective, in_scope=in_scope,
                                   out_of_scope=out_of_scope, invariants=invs, acceptance_criteria=criteria,
                                   guardrails=g, global_invariants=global_invs, updated_at=self.now)
            live_t1_roots = [n.node_id for n in self.nodes.values()
                             if n.track_id == 'T1' and n.parent_node_id is None and n.status not in m.RETIRED]
            if 'P1' in self.nodes and live_t1_roots == ['P1'] and objective != old_track.objective:
                self.update_node('P1', statement=objective)
        else:
            self.charter = replace(old, version=old.version + 1, guardrails=g, global_invariants=global_invs, updated_at=self.now)
        self.event('CHARTER_AMENDED', tid, c.rationale)
        return m.WriteResult(version=self.charter.version, track_id=tid, node_ids=self.root_nodes(tid))

    def update_node(self, nid, *, touch=False, **changes):
        node = self.node(nid)
        if touch or any(getattr(node, key) != value for key, value in changes.items()):
            self.nodes[nid] = replace(node, revision=node.revision + int(nid not in self.versioned), updated_at=self.now, **changes)
            self.versioned.add(nid)

    @staticmethod
    def check_revision(node, expected):
        if expected is not None and expected != node.revision:
            raise ValueError(f'Revision conflict on {node.node_id}: expected {expected}, current revision={node.revision}')

    def node(self, nid):
        return lookup(self.nodes, nid, 'node')

    def running(self):
        return [r for r in self.assignments.values() if r.status == 'RUNNING']

    def new_approach(self, nid, summary, rule):
        aid = self.allocate('A')
        self.approaches[aid] = m.Approach(aid, nid, summary, 'ACTIVE', None, rule, self.now, self.now)
        return aid

    def active_approach(self, nid):
        return next((a for a in self.approaches.values() if a.node_id == nid and a.status == 'ACTIVE'), None)

    def route_children(self, nid):
        route = self.active_approach(nid)
        return [n for n in self.nodes.values() if route and n.approach_id == route.approach_id and n.status not in m.RETIRED]

    def blocked_by_edge(self, node):
        branch = {*node.ancestor_path, node.node_id}
        return any(e.to_node_id in branch and e.relation == 'BLOCKS' and e.status == 'ACTIVE' for e in self.edges.values())

    def check_claims(self, ids, *, usable=False):
        for cid in ids:
            claim = lookup(self.claims, cid, 'claim')
            if usable and claim.status in m.INVALID:
                self.warnings.append(f'{cid} is no longer a usable claim ({claim.status})')

    def check_artifacts(self, ids):
        for fid in ids:
            lookup(self.artifacts, fid, 'artifact')

    def _ensure_track_active(self, tid: str, reason: str):
        tr = self.tracks.get(tid)
        if tr is not None and tr.status != 'ACTIVE':
            self.warnings.append(f'Reopened track {tid} from {tr.status} to ACTIVE ({reason})')
            self.tracks[tid] = replace(tr, status='ACTIVE', status_reason=f'reopened: {reason}',
                                       version=tr.version + 1, updated_at=self.now)
            self.event('TRACK_REOPENED', tid, reason)

    def create_node(self, parent, draft, refs, *, track_id: str | None = None):
        required(draft.statement, 'statement')
        self.check_claims(draft.assumed_claim_ids or (), usable=True)
        if draft.temp_ref is not None and (not draft.temp_ref.startswith('$') or len(draft.temp_ref) < 2 or draft.temp_ref in refs):
            raise ValueError('temp_ref must be a unique $name')
        nid = self.allocate('P')
        if parent is None:
            tid = required(track_id, 'track_id')
            self.track(tid)
            self._ensure_track_active(tid, 'new parallel root')
            self.new_approach(nid, 'Default approach', 'ALL_CHILDREN')
            aid = None
            parent_nid, depth, ancestor_path = None, 0, ()
            kind = draft.kind or 'GOAL'
            priority = draft.priority or 100
        else:
            if track_id is not None and track_id != parent.track_id:
                raise ValueError(f'Parent {parent.node_id} belongs to {parent.track_id}, not {track_id}')
            tid = parent.track_id
            if parent.depth + 1 > self.charter.guardrails.max_problem_depth:
                self.warnings.append(f'Child of {parent.node_id} exceeds max_problem_depth')
            active = [r.assignment_id for r in self.running() if r.node_id == parent.node_id]
            if active:
                self.warnings.append(f'Parent node {parent.node_id} still has running assignment(s): {", ".join(active)}')
            if self.node(parent.node_id).status != 'DOING':
                self.set_status(parent.node_id, 'DOING')
            self._ensure_track_active(tid, f'child {nid} created under {parent.node_id}')
            route = self.active_approach(parent.node_id)
            aid = route.approach_id if route else self.new_approach(parent.node_id, 'Default approach', 'ALL_CHILDREN')
            parent_nid, depth, ancestor_path = parent.node_id, parent.depth + 1, parent.ancestor_path + (parent.node_id,)
            kind = draft.kind or 'INVESTIGATION'
            priority = draft.priority or 50
        self.nodes[nid] = m.Node(nid, parent_nid, aid, depth, ancestor_path,
                                 kind, draft.statement, draft.why_it_matters or '',
                                 draft.done_definition or '', draft.scope_tags or (), draft.owned_paths or (),
                                 priority, draft.status or 'TODO', self.now, self.now,
                                 assumed_claim_ids=draft.assumed_claim_ids or (), resolution_summary=draft.resolution_summary or '',
                                 manual_block=draft.status == 'BLOCKED', needs_recheck=bool(draft.needs_recheck) and draft.status != 'DONE',
                                 awaiting_verification=bool(draft.awaiting_verification) and draft.status != 'DONE',
                                 assignee_instance_id=draft.assignee_instance_id, assignee_definition_id=draft.assignee_definition_id,
                                 track_id=tid)
        self.versioned.add(nid)
        if draft.temp_ref:
            refs[draft.temp_ref] = nid
        return nid

    def cancel_run(self, run, reason):
        self.assignments[run.assignment_id] = replace(run, status='CANCELLED', outcome='CANCELLED',
                                                      result_summary=reason, finished_at=self.now, updated_at=self.now)
        self.event('RUN_CANCELLED', run.assignment_id, reason)
        self.cancelled.append(run.assignment_id)
        self.warnings.append(f'Cancelled assignment {run.assignment_id} on {run.node_id}: {reason}')

    def abandon(self, nid, reason):
        branch = {n.node_id for n in self.nodes.values() if nid == n.node_id or nid in n.ancestor_path}
        retired = {k for k in branch if k == nid or self.node(k).status not in m.TERMINAL}
        for k in sorted(retired):
            self.update_node(k, status='CANCELLED', resolution_summary=reason, manual_block=False, awaiting_verification=False)
        for run in self.running():
            if run.node_id in branch:
                self.cancel_run(run, reason)
        for e in tuple(self.edges.values()):
            if e.from_node_id in retired and e.status == 'ACTIVE' and e.relation == 'BLOCKS':
                self.waive_block(e)
        for a in tuple(self.approaches.values()):
            if a.node_id in retired and a.status == 'ACTIVE':
                self.approaches[a.approach_id] = replace(a, status='ABANDONED', abandon_reason=reason, updated_at=self.now)

    def waive_block(self, edge, reason='source cancelled', *, mark_dirty=True):
        self.edges[edge.edge_id] = replace(edge, status='WAIVED', updated_at=self.now)
        self.warnings.append(f'Waived BLOCKS {edge.edge_id}: {edge.from_node_id} -> {edge.to_node_id}')
        self.event('BLOCK_WAIVED', edge.edge_id, reason)
        if mark_dirty and self.node(edge.to_node_id).status not in m.RETIRED:
            self.dirty((edge.to_node_id,))

    def link(self, source, dest, relation, reason):
        if source.node_id == dest.node_id and relation == 'BLOCKS':
            raise ValueError('Cycle: self-blocking dependency')
        status = 'SATISFIED' if relation == 'BLOCKS' and source.status == 'DONE' else 'ACTIVE'
        key = (source.node_id, dest.node_id, relation)
        existing = next((e for e in self.edges.values() if (e.from_node_id, e.to_node_id, e.relation) == key), None)
        eid = existing.edge_id if existing else self.allocate('E')
        self.edges[eid] = m.Edge(eid, *key, reason, status, existing.created_at if existing else self.now, self.now)
        return eid

    def merge(self, node, target):
        if node.track_id != target.track_id:
            raise ValueError(f'Cannot merge across tracks ({node.track_id} -> {target.track_id})')
        if not node.parent_node_id:
            active_roots = [n for n in self.nodes.values() if n.track_id == node.track_id and n.parent_node_id is None and n.status not in m.RETIRED]
            if len(active_roots) <= 1:
                raise ValueError(f'Cannot merge the sole active root node of track {node.track_id}')
        if node.node_id == target.node_id or node.node_id in target.ancestor_path:
            raise ValueError('Cycle: cannot merge into self or descendant')
        live_children = [n for n in self.nodes.values() if n.parent_node_id == node.node_id and n.status not in m.TERMINAL]
        if target.status in m.TERMINAL:
            self.warnings.append(f'MERGE reopened target {target.node_id} ({target.status})')
        for run in self.running():
            if run.node_id in {node.node_id, target.node_id} or node.node_id in self.node(run.node_id).ancestor_path:
                self.warnings.append(f'MERGE involves running assignment {run.assignment_id} on {run.node_id}')
                if run.node_id == node.node_id:
                    self.cancel_run(run, f'merged into {target.node_id}')
        self.set_status(target.node_id, 'DOING')
        target = self.node(target.node_id)
        if live_children:
            route = self.active_approach(target.node_id)
            aid = route.approach_id if route else self.new_approach(target.node_id, 'Merged work', 'ALL_CHILDREN')
            moved = {n.node_id for n in live_children}
            for child in tuple(self.nodes.values()):
                if child.node_id not in moved and moved.isdisjoint(child.ancestor_path):
                    continue
                path = (*target.ancestor_path, target.node_id, *child.ancestor_path[node.depth + 1:])
                if len(path) > self.charter.guardrails.max_problem_depth:
                    self.warnings.append(f'Merged node {child.node_id} exceeds max_problem_depth')
                self.update_node(child.node_id, depth=len(path), ancestor_path=path,
                                 parent_node_id=target.node_id if child.node_id in moved else child.parent_node_id,
                                 approach_id=aid if child.node_id in moved else child.approach_id)
            old_route = self.active_approach(node.node_id)
            if old_route:
                self.approaches[old_route.approach_id] = replace(old_route, status='ABANDONED', abandon_reason='merged', updated_at=self.now)
        for e in tuple(self.edges.values()):
            if e.status != 'ACTIVE' or node.node_id not in (e.from_node_id, e.to_node_id):
                continue
            source = target if e.from_node_id == node.node_id else self.node(e.from_node_id)
            dest = target if e.to_node_id == node.node_id else self.node(e.to_node_id)
            if source.node_id == dest.node_id and e.relation == 'BLOCKS':
                self.waive_block(e, f'endpoints merged into {target.node_id}', mark_dirty=False)
                continue
            self.edges[e.edge_id] = replace(e, status='WAIVED', updated_at=self.now)
            if source.node_id != dest.node_id:
                self.link(source, dest, e.relation, e.reason)
        self.update_node(node.node_id, status='CANCELLED', merged_into_node_id=target.node_id, manual_block=False, awaiting_verification=False)

    def set_status(self, nid, status):
        node = self.node(nid)
        if status == 'DONE':
            self.solve(nid, node.resolution_summary)
            return
        self.update_node(nid, status=status, manual_block=status == 'BLOCKED')
        if status not in {'TODO', 'DOING'}:
            return
        self._ensure_track_active(node.track_id, f'{nid} -> {status}')
        self.update_node(nid, merged_into_node_id=None)
        chain = (*node.ancestor_path, nid)
        for k in chain:
            if k != nid and self.node(k).status != 'DONE':
                continue
            if k != nid:
                self.update_node(k, status='DOING', manual_block=False)
            if not self.active_approach(k):
                route = next((a for a in reversed(tuple(self.approaches.values())) if a.node_id == k and a.status == 'SUCCEEDED'), None)
                if route:
                    self.approaches[route.approach_id] = replace(route, status='ACTIVE', updated_at=self.now)
            self.dirty(self.unfreeze_downstream(k))
        for nid in chain:
            n = self.node(nid)
            if n.parent_node_id and self.approaches[n.approach_id].status != 'ACTIVE':
                route = self.active_approach(n.parent_node_id)
                aid = route.approach_id if route else self.new_approach(n.parent_node_id, 'Reopened work', 'ALL_CHILDREN')
                self.update_node(nid, approach_id=aid)
                self.event('ROUTE_REATTACHED', nid, 'explicit REOPEN', (n.approach_id, aid))

    def unfreeze_downstream(self, nid):
        outputs = set(self.node(nid).output_claim_ids)
        targets = {n.node_id for n in self.nodes.values() if outputs.intersection(n.assumed_claim_ids)}
        for e in tuple(self.edges.values()):
            if e.from_node_id == nid and e.relation == 'BLOCKS' and e.status != 'WAIVED':
                if e.status == 'SATISFIED':
                    self.edges[e.edge_id] = replace(e, status='ACTIVE', updated_at=self.now)
                targets.add(e.to_node_id)
        return targets

    def dirty(self, node_ids):
        for nid in set(node_ids):
            self.update_node(nid, needs_recheck=True)
            for ancestor in self.node(nid).ancestor_path:
                if self.node(ancestor).status == 'DONE':
                    self.update_node(ancestor, needs_recheck=True)

    def revise(self, node, op, rationale):
        nid = node.node_id
        active = [r for r in self.running() if r.node_id == nid]
        if node.merged_into_node_id is not None:
            self.warnings.append(f'{nid} was previously merged into {node.merged_into_node_id}')
        self.check_claims(op.assumed_claim_ids or (), usable=True)
        changes = {f.name: getattr(op, f.name) for f in fields(m.NodeDraft)
                   if f.name not in {'temp_ref', 'status'} and getattr(op, f.name) is not None}
        changes.update(dict.fromkeys(op.clear_assignee_fields))
        self.update_node(nid, touch=True, **changes)
        status = op.status
        if op.execution_mode == 'restart':
            for run in active:
                self.cancel_run(run, op.reason or rationale)
            self.update_node(nid, awaiting_verification=False, manual_block=False)
            status = status or 'TODO'
        elif op.op_type == 'REVISE' and not active and status is None:
            status = 'TODO'
            self.update_node(nid, awaiting_verification=False)
        if op.invalidate_verification or op.invalidate_claim_ids:
            self.invalidate_outputs(node, op.invalidate_claim_ids, op.reason or rationale)
        if status == 'CANCELLED':
            has_live_children = any(n.parent_node_id == nid and n.status not in m.RETIRED for n in self.nodes.values())
            has_live_runs = any(r.node_id == nid for r in self.running())
            if has_live_children or has_live_runs:
                raise ValueError(
                    f'Cannot set {nid} to CANCELLED via {op.op_type} while it has active children or running assignments; '
                    'use op_type="ABANDON" instead'
                )
        if status:
            self.set_status(nid, status)
        seq = self.event(op.op_type, nid, op.reason or rationale, (f'r{self.node(nid).revision}',))
        if not active or op.execution_mode != 'steer':
            return ()
        self.update_node(nid, amended_event_seq=seq)
        for run in active:
            paths = unique((*run.owned_paths, *(op.owned_paths or ())))
            if run.role == 'EXECUTE' and any(other.assignment_id != run.assignment_id and other.role == 'EXECUTE'
                                             and paths_overlap(paths, other.owned_paths) for other in self.running()):
                self.warnings.append(f'Conflict with running assignment owned_paths: {run.assignment_id}')
            self.assignments[run.assignment_id] = replace(run, owned_paths=paths, updated_at=self.now,
                watch_scope_tags=unique((*run.watch_scope_tags, *(op.scope_tags or ()))))
        return tuple(run_ref(run) for run in active)

    def mutate_plan(self, command):
        if not 1 <= len(command.ops) <= 50:
            raise ValueError('ops must contain 1 to 50 mutations')
        required(command.rationale, 'rationale')
        refs, added, pitfalls, approaches, steer = {}, [], [], [], {}
        def node(key):
            return self.node(refs.get(key, key))
        for op in command.ops:
            self.versioned.clear()
            kind = op.op_type
            if kind == 'CREATE':
                if op.parent_node_id:
                    parent = node(op.parent_node_id)
                    self.check_revision(parent, op.expected_revision)
                    nid = self.create_node(parent, op, refs, track_id=op.track_id)
                elif op.track_id:
                    nid = self.create_node(None, op, refs, track_id=op.track_id)
                else:
                    raise ValueError(
                        'CREATE requires parent_node_id (child node) or track_id (parallel root in an existing track); '
                        'use orchestration_manage_charter(action="ADD_TRACK") for a new independent task'
                    )
                added.append(nid)
            elif kind in {'LINK', 'UNLINK'}:
                if kind == 'UNLINK' and op.edge_id:
                    edge = lookup(self.edges, op.edge_id, 'edge')
                    self.check_revision(node(edge.from_node_id), op.expected_revision)
                else:
                    source, dest = node(op.from_node_id), node(op.to_node_id)
                    self.check_revision(source, op.expected_revision)
                    relation = required(op.relation, 'relation')
                    if kind == 'LINK':
                        eid = self.link(source, dest, relation, op.reason or command.rationale)
                    else:
                        edge = next((e for e in self.edges.values() if (e.from_node_id, e.to_node_id, e.relation) ==
                                     (source.node_id, dest.node_id, relation)), None)
                        required(edge, 'existing edge')
                if kind == 'UNLINK':
                    eid = edge.edge_id
                    self.edges[eid] = replace(edge, status='WAIVED', updated_at=self.now)
                self.event(kind, eid, command.rationale)
                continue
            else:
                n = node(op.node_id)
                nid = n.node_id
                self.check_revision(n, op.expected_revision)
                if kind in {'AMEND', 'REVISE'}:
                    for ref in self.revise(n, op, command.rationale):
                        steer[ref.assignment_id] = ref
                    continue
                elif kind in {'SPLIT', 'PIVOT_APPROACH'}:
                    self.update_node(nid, touch=True)
                    route = self.active_approach(nid)
                    if kind == 'PIVOT_APPROACH':
                        reason = required(op.abandon_reason, 'abandon_reason')
                        if route:
                            self.approaches[route.approach_id] = replace(route, status='ABANDONED', abandon_reason=reason, updated_at=self.now)
                            for child in tuple(self.nodes.values()):
                                if child.approach_id == route.approach_id and child.status not in m.TERMINAL:
                                    self.abandon(child.node_id, reason)
                        pitfalls.append(self.record_claim(m.ClaimDraft(claim_type='PITFALL', statement=reason, rationale=command.rationale,
                                                                      scope_tags=n.scope_tags, status='VERIFIED'), nid, None))
                        route = None
                    elif not op.children:
                        raise ValueError('SPLIT requires children')
                    if not route:
                        approaches.append(self.new_approach(nid, op.strategy_summary or 'New approach', op.completion_rule or 'ALL_CHILDREN'))
                    elif op.completion_rule or op.strategy_summary:
                        self.approaches[route.approach_id] = replace(route, completion_rule=op.completion_rule or route.completion_rule,
                                                                     strategy_summary=op.strategy_summary or route.strategy_summary, updated_at=self.now)
                    added.extend(self.create_node(n, draft, refs) for draft in op.children)
                elif kind == 'ABANDON':
                    self.abandon(nid, op.abandon_reason or command.rationale)
                elif kind == 'MERGE':
                    self.merge(n, node(op.target_node_id))
                elif kind == 'REOPEN':
                    for run in self.running():
                        if run.node_id == nid:
                            self.warnings.append(f'{nid} still has running assignment {run.assignment_id}; consider REVISE with restart')
                    self.set_status(nid, 'TODO')
                    self.update_node(nid, touch=True, awaiting_verification=False, needs_recheck=False)
            self.event(kind, nid, command.rationale)
        return m.WriteResult(node_ids=tuple(added), approach_ids=tuple(approaches), claim_ids=tuple(pitfalls), ref_map=refs,
            running_assignments_requiring_steer=tuple(ref for rid, ref in steer.items() if self.assignments[rid].status == 'RUNNING'))

    def recompute(self):
        # A parent starts before its children, and finishes after them. Collapsing
        # these two events into a single vertex misses cross-subtree deadlocks.
        successors = defaultdict(set)
        indegree = {(n.node_id, phase): 0 for n in self.nodes.values() if n.status not in m.RETIRED for phase in (0, 1)}
        blocked = set()
        children = defaultdict(list)
        active_routes = {a.node_id: a for a in self.approaches.values() if a.status == 'ACTIVE'}
        for n in self.nodes.values():
            parent_route = active_routes.get(n.parent_node_id)
            if n.status not in m.RETIRED and parent_route and n.approach_id == parent_route.approach_id:
                children[n.parent_node_id].append(n.node_id)
            if n.status in m.RETIRED:
                continue
            successors[n.node_id, 0].add((n.node_id, 1))
            if (n.parent_node_id, 0) in indegree:
                successors[n.parent_node_id, 0].add((n.node_id, 0))
                successors[n.node_id, 1].add((n.parent_node_id, 1))
        for e in self.edges.values():
            if e.relation != 'BLOCKS' or e.status != 'ACTIVE' or self.node(e.to_node_id).status in m.RETIRED:
                continue
            if self.node(e.from_node_id).status in m.RETIRED:
                self.waive_block(e)
                continue
            successors[e.from_node_id, 1].add((e.to_node_id, 0))
            blocked.add(e.to_node_id)
        for neighbors in successors.values():
            for target in neighbors:
                indegree[target] += 1
        queue = deque(k for k, d in indegree.items() if d == 0)
        visited = 0
        while queue:
            vertex = queue.popleft()
            visited += 1
            for dest in successors[vertex]:
                indegree[dest] -= 1
                if not indegree[dest]:
                    queue.append(dest)
        if visited != len(indegree):
            raise ValueError('Cycle in start/finish dependency graph')
        for n in sorted(self.nodes.values(), key=lambda item: -item.depth):
            nid = n.node_id
            if not children[nid] and n.status in {'TODO', 'BLOCKED'} and not n.manual_block:
                self.update_node(nid, status='TODO' if blocked.isdisjoint((*n.ancestor_path, nid)) else 'BLOCKED')

    def conflicts(self, nid, role, paths, running):
        active_routes = {a.node_id: a for a in self.approaches.values() if a.status == 'ACTIVE'}
        parents = {
            n.parent_node_id
            for n in self.nodes.values()
            if n.status not in m.RETIRED
            and active_routes.get(n.parent_node_id)
            and n.approach_id == active_routes[n.parent_node_id].approach_id
        }
        empty_children_parents = {
            n.parent_node_id
            for n in self.nodes.values()
            if n.status in m.RETIRED
            and active_routes.get(n.parent_node_id)
            and n.approach_id == active_routes[n.parent_node_id].approach_id
        } - parents
        running_ids = {r.node_id for r in running}
        doing_leaves = [
            n for n in self.nodes.values()
            if n.status == 'DOING' and n.node_id not in parents and n.node_id not in running_ids and n.node_id != nid
            and not (n.node_id in empty_children_parents and not n.assignee_instance_id)
        ]
        others = running_ids | {n.node_id for n in doing_leaves}
        if nid in running_ids:
            return True
        for e in self.edges.values():
            if e.relation == 'CONFLICTS_WITH' and e.status == 'ACTIVE':
                if e.from_node_id == nid and e.to_node_id in others or e.to_node_id == nid and e.from_node_id in others:
                    return True
        if role != 'EXECUTE':
            return False
        return (
            any(paths_overlap(paths, r.owned_paths) for r in running if r.role == 'EXECUTE')
            or any(paths_overlap(paths, n.owned_paths) for n in doing_leaves if n.owned_paths)
        )

    def check_instance(self, run, instance):
        if not instance:
            return
        if any(r.assignment_id != run.assignment_id and r.child_agent_instance_id == instance for r in self.running()):
            self.warnings.append(f'Instance {instance} already owns a running assignment')
        if run.role == 'VERIFY' and any(r.node_id == run.node_id and r.role == 'EXECUTE' and r.child_agent_instance_id == instance
                                        for r in self.assignments.values()):
            self.warnings.append(f'VERIFY on {run.node_id} is not independent of historical EXECUTE instance {instance}')

    def bind(self, c):
        self.check_claims(c.claim_ids, usable=True)
        self.check_artifacts(c.artifact_ids)
        if c.action == 'BIND':
            n = self.node(c.node_id)
            role = required(c.role, 'role')
            definition = required(c.agent_definition_id, 'agent_definition_id')
            if n.status == 'CANCELLED':
                self.warnings.append(f'{n.node_id} is CANCELLED: REOPEN before BIND; no assignment created')
                return m.WriteResult(node_ids=(n.node_id,))
            if n.status == 'BLOCKED' or self.blocked_by_edge(n):
                self.warnings.append(f'{n.node_id} is blocked; dispatching anyway')
            if self.route_children(n.node_id):
                self.warnings.append(f'BIND on non-leaf {n.node_id}')
            running = self.running()
            if len(running) >= self.charter.guardrails.max_parallel_runs:
                self.warnings.append('max_parallel_runs reached; dispatching anyway')
            paths = unique((*n.owned_paths, *(c.owned_paths or ())))
            if self.conflicts(n.node_id, role, paths, running):
                self.warnings.append(f'Conflict with running assignment (node, CONFLICTS_WITH or owned_paths) on {n.node_id}')
            claims = unique((*n.assumed_claim_ids, *c.claim_ids))
            self.check_claims(claims, usable=True)
            rid = self.allocate('R')
            tags = unique((*n.scope_tags, *c.watch_scope_tags))
            text = self.work_order(rid, n, role, claims, c.artifact_ids, paths, c.extra_instructions)
            run = m.Assignment(rid, n.node_id, c.child_agent_instance_id, definition, role, 'RUNNING', tags, claims,
                               c.artifact_ids, paths, text, self.watermark, None, '', '', self.now, None, self.now, self.actor)
            self.check_instance(run, c.child_agent_instance_id)
            self.set_status(n.node_id, 'DOING')
            self.update_node(n.node_id, assignee_instance_id=c.child_agent_instance_id, assignee_definition_id=definition,
                             awaiting_verification=role == 'VERIFY')
        else:
            run = self.owned_assignment(c.assignment_id)
            rid = run.assignment_id
            if run.status != 'RUNNING':
                self.warnings.append(f'{rid} already {run.status}; historical assignment unchanged')
                return m.WriteResult(assignment_id=rid, assignment=run)
            if c.action == 'ATTACH_INSTANCE':
                if run.child_agent_instance_id and run.child_agent_instance_id != c.child_agent_instance_id:
                    self.warnings.append(f'Replacing attached instance on {rid}')
                if c.agent_definition_id is not None and c.agent_definition_id != run.agent_definition_id:
                    raise ValueError('Worker definition mismatch')
                self.check_instance(run, required(c.child_agent_instance_id, 'child_agent_instance_id'))
                run = replace(run, child_agent_instance_id=c.child_agent_instance_id, updated_at=self.now)
                self.update_node(run.node_id, assignee_instance_id=c.child_agent_instance_id, assignee_definition_id=run.agent_definition_id)
            elif c.action == 'MARK_SYNCED':
                run = replace(run, last_synced_event_seq=self.watermark, injected_claim_ids=unique((*run.injected_claim_ids, *c.claim_ids)),
                              injected_artifact_ids=unique((*run.injected_artifact_ids, *c.artifact_ids)), updated_at=self.now)
            else:
                self.cancel_run(run, required(c.reason, 'reason'))
                if c.node_next_status in {'CANCELLED', 'ABANDONED'}:
                    self.abandon(run.node_id, c.reason)
                else:
                    self.set_status(run.node_id, 'TODO' if c.node_next_status == 'READY' else c.node_next_status)
                    self.update_node(run.node_id, awaiting_verification=False)
                return m.WriteResult(assignment_id=rid, assignment=self.assignments[rid])
        self.assignments[rid] = run
        self.event(c.action, rid, c.reason, (run.node_id,))
        return m.WriteResult(assignment_id=rid, assignment=run, work_order_markdown=run.work_order_markdown)

    def owned_assignment(self, rid):
        run = lookup(self.assignments, rid, 'assignment')
        if run.owner_instance_id != self.actor:
            raise ValueError(f'Unknown assignment for this owner: {rid}')
        return run

    def work_order(self, rid, n, role, claims, artifacts, paths, instructions):
        tr = self.track(n.track_id)
        branch = {*n.ancestor_path, n.node_id}
        hard_rules = [
            *(f'{i.id}: {i.rule}' for i in self.charter.global_invariants if i.severity == 'HARD'),
            *(f'{i.id}: {i.rule}' for i in tr.invariants if i.severity == 'HARD'),
        ]
        criteria = [i for i in tr.acceptance_criteria if i.owner_node_id is None or i.owner_node_id in branch]
        lines = [f'# 工单 {rid} · [{tr.track_id}] {tr.title} · {n.node_id} · {role}', f'总目标：{tr.objective}',
                 '范围内：' + '；'.join(tr.in_scope), '范围外：' + '；'.join(tr.out_of_scope),
                 'HARD 红线：' + '；'.join(hard_rules),
                 '祖先目标链：' + ' → '.join(f'{nid}: {self.node(nid).statement}' for nid in n.ancestor_path),
                 f'本节点：{n.statement}', f'原因：{n.why_it_matters}', f'完工标准：{n.done_definition}',
                 '验收项：' + '；'.join(f'{i.id}: {i.description} ({i.verification_method})' for i in criteria),
                 'owned_paths 写盘边界：' + (', '.join(paths) or '未指定；需写盘时先确认边界'), '## 注入结论与产物']
        for cid in claims:
            c = self.claims[cid]
            src_track = self.node(c.source_node_id).track_id if c.source_node_id and c.source_node_id in self.nodes else None
            tag = f'[跨任务前置引用:{src_track}] ' if src_track and src_track != n.track_id else ''
            lines.append(f'- {tag}{cid} [{c.status}/{c.claim_type}] {c.statement}；依据：{c.rationale}；证据：{", ".join(c.evidence_artifact_ids)}')
        for fid in artifacts:
            a = self.artifacts[fid]
            src_track = self.node(a.produced_by_node_id).track_id if a.produced_by_node_id in self.nodes else None
            tag = f'[跨任务前置引用:{src_track}] ' if src_track and src_track != n.track_id else ''
            lines.append(f'- {tag}{fid} [{a.kind}] {a.uri} — {a.summary}' + (f' ({a.checksum})' if a.checksum else ''))
        if instructions:
            lines.append(instructions)
        lines.extend(('## 交卷模板', f'工单/节点：{rid} / {n.node_id}',
                      '结论与完工标准覆盖：', '证据与产物（路径、命令、结果）：', '改动范围与交付状态：', '遗留问题与建议裁决：'))
        return '\n'.join(lines)

    def record_artifacts(self, nid: str, assignment_id: str, drafts) -> list[str]:
        fids = []
        for a in drafts:
            fid = self.allocate('F')
            self.artifacts[fid] = m.Artifact(fid, a.kind, a.uri, a.summary, a.checksum, nid, assignment_id, self.now)
            self.event('ARTIFACT_CREATED', fid, a.summary)
            fids.append(fid)
        if fids:
            self.update_node(nid, output_artifact_ids=unique((*self.node(nid).output_artifact_ids, *fids)))
        return fids

    def record_claim(self, draft, nid, rid):
        self.check_artifacts(draft.evidence_artifact_ids)
        cid = self.allocate('C')
        seq = self.event('CLAIM_' + draft.status, cid, draft.rationale, draft.scope_tags)
        self.claims[cid] = m.Claim(cid, draft.claim_type, draft.scope_tags, draft.statement, draft.rationale,
                                   draft.evidence_artifact_ids, draft.status, None, nid, rid, self.now, self.now,
                                   seq if draft.status == 'VERIFIED' else 0, seq)
        if nid:
            self.update_node(nid, output_claim_ids=unique((*self.node(nid).output_claim_ids, cid)))
        return cid

    def impacted(self):
        impacts = []
        for r in self.running():
            invalid = tuple(cid for cid in r.injected_claim_ids if self.claims[cid].status in m.INVALID
                            and self.claims[cid].status_event_seq > r.last_synced_event_seq)
            news = tuple(c.claim_id for c in self.claims.values() if c.status == 'VERIFIED' and c.verified_seq > r.last_synced_event_seq
                         and c.claim_type != 'HYPOTHESIS' and set(c.scope_tags).intersection(r.watch_scope_tags))
            if invalid or news:
                impacts.append(m.Impact(r.assignment_id, r.child_agent_instance_id, invalid, news))
        return tuple(impacts)

    def acceptance(self, node: m.Node, ids, evidence):
        if not ids:
            return
        self.check_claims(evidence)
        by_id = {item.id: (tid, item) for tid, tr in self.tracks.items() for item in tr.acceptance_criteria}
        unknown = set(ids) - by_id.keys()
        if unknown:
            raise ValueError(f'Unknown acceptance criteria: {", ".join(sorted(unknown))}')
        branch = {*node.ancestor_path, node.node_id}
        for cid in ids:
            tid, item = by_id[cid]
            if tid != node.track_id:
                raise ValueError(f'Acceptance criterion {cid} belongs to {tid}, not {node.track_id}')
            if item.owner_node_id is not None and item.owner_node_id not in branch:
                raise ValueError(f'Acceptance criterion {cid} is owned by {item.owner_node_id}, outside {node.node_id} branch')
        valid_verified = []
        cross_track = []
        for cid in unique(evidence):
            claim = self.claims[cid]
            if claim.status != 'VERIFIED':
                continue
            src_track = self.node(claim.source_node_id).track_id if claim.source_node_id and claim.source_node_id in self.nodes else None
            if src_track is not None and src_track != node.track_id:
                cross_track.append(cid)
                continue
            valid_verified.append(cid)
        if cross_track:
            self.warnings.append(f'Ignored cross-track claim(s) for {node.track_id} acceptance: {", ".join(cross_track)}')
        verified = tuple(valid_verified)
        if not verified:
            self.warnings.append(f'{", ".join(ids)} 未点亮：缺少 VERIFIED 证据')
            return
        tr = self.track(node.track_id)
        criteria = tuple(replace(i, status='MET', evidence_claim_ids=unique((*i.evidence_claim_ids, *verified)))
                         if i.id in ids else i for i in tr.acceptance_criteria)
        self.tracks[node.track_id] = replace(tr, acceptance_criteria=criteria, updated_at=self.now)
        if node.track_id == 'T1':
            self.charter = replace(self.charter, acceptance_criteria=criteria, updated_at=self.now)

    def solve(self, nid, summary):
        if self.blocked_by_edge(self.node(nid)):
            self.warnings.append(f'{nid} is still blocked by an upstream dependency')
        route = self.active_approach(nid)
        live_children = self.route_children(nid)
        if not (route and route.completion_rule == 'ANY_CHILD' and any(ch.status == 'DONE' for ch in live_children)):
            for child in live_children:
                if child.status != 'DONE':
                    self.warnings.append(f'Unfinished child {child.node_id} ({child.status}) under {nid}')
        for run in self.running():
            if nid == run.node_id or nid in self.node(run.node_id).ancestor_path:
                self.warnings.append(f'Running assignment {run.assignment_id} on {run.node_id} while closing {nid}')
        self.update_node(nid, status='DONE', resolution_summary=summary, manual_block=False,
                         needs_recheck=False, awaiting_verification=False)
        route = self.active_approach(nid)
        if route:
            self.approaches[route.approach_id] = replace(route, status='SUCCEEDED', updated_at=self.now)
        for e in tuple(self.edges.values()):
            if e.from_node_id == nid and e.relation == 'BLOCKS' and e.status == 'ACTIVE':
                self.edges[e.edge_id] = replace(e, status='SATISFIED', updated_at=self.now)

    def adjudicate(self, c):
        if c.action == 'MANAGE_CLAIM':
            return self.manage_claim(c)
        if c.action == 'REQUEST_CHANGES':
            return self.request_changes(c)
        if c.action == 'CLOSE_PARENT':
            n = self.node(c.node_id)
            self.check_revision(n, c.expected_revision)
            route = self.active_approach(n.node_id)
            children = self.route_children(n.node_id)
            if not children:
                self.warnings.append(f'Parent is not ready to close automatically: {n.node_id} has no child nodes; closed explicitly')
            summary = required(c.resolution_summary, 'resolution_summary')
            raw_promoted = unique(c.promoted_claim_ids)
            self.check_claims(raw_promoted, usable=True)
            promoted_list = []
            cross_promoted = []
            for cid in raw_promoted:
                claim = self.claims[cid]
                src_track = self.node(claim.source_node_id).track_id if claim.source_node_id and claim.source_node_id in self.nodes else None
                if src_track is not None and src_track != n.track_id:
                    cross_promoted.append(cid)
                else:
                    promoted_list.append(cid)
            if cross_promoted:
                self.warnings.append(f'Ignored cross-track claim(s) on {n.node_id}: {", ".join(cross_promoted)}')
            promoted = tuple(promoted_list)
            fids = self.record_artifacts(n.node_id, '', c.artifacts_to_record)
            recorded_cids = tuple(self.record_claim(item, n.node_id, None) for item in c.claims_to_record)
            evidence = unique((*promoted, *recorded_cids))
            self.acceptance(n, c.mark_acceptance_criteria_ids, evidence)
            self.update_node(n.node_id, output_claim_ids=unique((*self.node(n.node_id).output_claim_ids, *evidence)))
            self.solve(n.node_id, summary)
            if route and route.completion_rule == 'ANY_CHILD' and any(ch.status == 'DONE' for ch in children):
                for ch in children:
                    if ch.status == 'TODO' and not any(ch.node_id in (*self.node(r.node_id).ancestor_path, r.node_id) for r in self.running()):
                        self.abandon(ch.node_id, 'sibling_satisfied_any_child')
            self.event(c.action, n.node_id, summary, (*evidence, *fids))
            return m.WriteResult(node_ids=(n.node_id,), claim_ids=evidence, artifact_ids=tuple(fids),
                                 impacted_running_assignments=self.impacted())
        run = self.owned_assignment(c.assignment_id)
        if run.status == 'CANCELLED':
            self.warnings.append(f'{run.assignment_id} was CANCELLED; stale receipt ignored')
            return m.WriteResult(assignment_id=run.assignment_id, assignment=run)
        verdict = required(c.verdict, 'verdict')
        n = self.node(run.node_id)
        self.check_revision(n, c.expected_revision)
        historical = run.status != 'RUNNING'
        if historical and verdict not in {'REJECT_RETRY', 'PARTIAL', 'BLOCKED'}:
            self.warnings.append(f'{run.assignment_id} already {run.status}; historical verdict unchanged')
            return m.WriteResult(assignment_id=run.assignment_id, assignment=run)
        if historical:
            self.warnings.append(f'{run.assignment_id} 原工单已终结，已在原节点应用修订并可随时重新 BIND 新工单')
        elif not run.child_agent_instance_id:
            self.warnings.append(f'Settling unattached reservation {run.assignment_id}')
        fids = self.record_artifacts(n.node_id, run.assignment_id, c.artifacts_to_record)
        cids = tuple(self.record_claim(item, n.node_id, run.assignment_id) for item in c.claims_to_record)
        if verdict == 'REJECT_RETRY':
            required(c.reject_reason, 'reject_reason')
        summary = c.resolution_summary or (c.reject_reason if verdict == 'REJECT_RETRY' else '')
        if not historical:
            self.finish_run(run, verdict, summary, c.reject_reason)
        if verdict == 'SOLVED':
            self.solve(n.node_id, summary)
        else:
            status = {'VERIFYING': 'DOING', 'BLOCKED': 'BLOCKED', 'PARTIAL': 'TODO', 'REJECT_RETRY': 'TODO'}[verdict]
            self.set_status(n.node_id, status)
            self.update_node(n.node_id, touch=True, resolution_summary=summary, awaiting_verification=verdict == 'VERIFYING',
                             attempt_count=n.attempt_count + int(verdict == 'REJECT_RETRY'))
        self.acceptance(n, c.mark_acceptance_criteria_ids, cids)
        rejected = verdict == 'REJECT_RETRY'
        self.event('HISTORICAL_FEEDBACK' if historical else verdict, run.assignment_id, summary or c.reject_reason, (n.node_id, *cids, *fids))
        return m.WriteResult(assignment_id=run.assignment_id, assignment=self.assignments[run.assignment_id], claim_ids=cids, artifact_ids=tuple(fids),
                             impacted_running_assignments=self.impacted(), circuit_breaker_tripped=rejected and
                             self.node(n.node_id).attempt_count >= self.charter.guardrails.max_attempts_before_circuit_break)

    def finish_run(self, run, verdict, summary, reason):
        self.assignments[run.assignment_id] = replace(run, status='ADJUDICATED', outcome=verdict, result_summary=summary,
                                                      reject_reason=reason, updated_at=self.now, finished_at=self.now)
        if run.child_agent_instance_id:
            n = self.node(run.node_id)
            p = self.profiles.get(run.child_agent_instance_id) or m.WorkerProfile(run.child_agent_instance_id, run.agent_definition_id)
            success, rejected = verdict in {'SOLVED', 'VERIFYING'}, verdict == 'REJECT_RETRY'
            self.profiles[p.child_agent_instance_id] = replace(p, completed_runs=p.completed_runs + success, rejected_runs=p.rejected_runs + rejected,
                consecutive_failures=0 if success else p.consecutive_failures + rejected, recent_node_ids=unique((n.node_id, *p.recent_node_ids))[:8],
                recent_scope_tags=unique((*n.scope_tags, *p.recent_scope_tags))[:12], updated_at=self.now)

    def request_changes(self, c):
        reason = required(c.reject_reason.strip() or c.rationale.strip(), 'reject_reason or rationale')
        run = self.owned_assignment(c.assignment_id) if c.assignment_id else None
        node = self.node(c.node_id or (run.node_id if run else None))
        if run and run.node_id != node.node_id:
            raise ValueError('assignment_id and node_id must refer to the same node')
        self.check_revision(node, c.expected_revision)
        # Snapshot and invalidate first: fresh feedback (even VERIFIED) is never swept up.
        self.invalidate_outputs(node, c.invalidate_claim_ids, reason, include_outputs=c.invalidate_verification)
        fids = self.record_artifacts(node.node_id, run.assignment_id if run else '', c.artifacts_to_record)
        cids = tuple(self.record_claim(d, node.node_id, run.assignment_id if run else None) for d in c.claims_to_record)
        for r in ([run] if run else [a for a in self.running() if a.node_id == node.node_id]):
            if r.status != 'RUNNING':
                self.warnings.append(f'{r.assignment_id} 原工单已终结，已在原节点应用修订并可随时重新 BIND 新工单')
            elif r.child_agent_instance_id:
                self.finish_run(r, 'REJECT_RETRY', reason, reason)
                self.event('REJECT_RETRY', r.assignment_id, reason, (node.node_id,))
            else:
                self.cancel_run(r, reason)
        self.set_status(node.node_id, 'TODO')
        self.update_node(node.node_id, touch=True, resolution_summary=reason, awaiting_verification=False, attempt_count=node.attempt_count + 1)
        self.event('REQUEST_CHANGES', node.node_id, reason, (*cids, *fids))
        self.acceptance(node, c.mark_acceptance_criteria_ids, cids)
        return m.WriteResult(node_ids=(node.node_id,), assignment_id=run.assignment_id if run else None,
            assignment=self.assignments[run.assignment_id] if run else None, claim_ids=cids, artifact_ids=tuple(fids),
            impacted_running_assignments=self.impacted())

    def invalidate_outputs(self, node, ids, reason, *, include_outputs=True):
        if include_outputs or ids:
            self.dirty(e.to_node_id for e in self.edges.values() if e.from_node_id == node.node_id
                       and e.relation == 'BLOCKS' and e.status != 'WAIVED')
        for cid in unique((*(node.output_claim_ids if include_outputs else ()), *ids)):
            claim = lookup(self.claims, cid, 'claim')
            src_track = self.node(claim.source_node_id).track_id if claim.source_node_id and claim.source_node_id in self.nodes else None
            if src_track is not None and src_track != node.track_id and cid not in ids:
                continue
            if claim.status not in m.INVALID:
                self.change_claim_status(claim, 'INVALIDATED', None, reason)

    def change_claim_status(self, claim, status, target, rationale):
        seq = self.event('CLAIM_' + status, claim.claim_id, rationale, (target,) if target else ())
        self.claims[claim.claim_id] = replace(claim, status=status, superseded_by_claim_id=target, updated_at=self.now,
            verified_seq=seq if status == 'VERIFIED' else claim.verified_seq, status_event_seq=seq)
        if status not in m.INVALID:
            return
        self.invalidated.append(claim.claim_id)
        self.dirty(n.node_id for n in self.nodes.values() if claim.claim_id in (*n.assumed_claim_ids, *n.output_claim_ids))
        if claim.source_node_id:
            self.dirty(e.to_node_id for e in self.edges.values() if e.from_node_id == claim.source_node_id
                       and e.relation == 'BLOCKS' and e.status != 'WAIVED')
        for tid, tr in tuple(self.tracks.items()):
            criteria = tuple(replace(i, status='UNMET') if i.status == 'MET' and not any(
                self.claims[cid].status == 'VERIFIED' for cid in i.evidence_claim_ids) else i for i in tr.acceptance_criteria)
            if criteria != tr.acceptance_criteria:
                self.tracks[tid] = replace(tr, acceptance_criteria=criteria, updated_at=self.now)
                if tid == 'T1':
                    self.charter = replace(self.charter, acceptance_criteria=criteria, updated_at=self.now)

    def manage_claim(self, c):
        action = required(c.claim_op, 'claim_op')
        if action == 'CREATE':
            nid = self.node(c.node_id or 'P1').node_id
            self.check_revision(self.node(nid), c.expected_revision)
            drafts = (c.claim,) if c.claim else c.claims_to_record
            if not drafts:
                raise ValueError('claim is required')
            ids = tuple(self.record_claim(draft, nid, None) for draft in drafts)
        else:
            claim = lookup(self.claims, c.claim_id, 'claim')
            if c.expected_revision is not None:
                self.check_revision(self.node(c.node_id or claim.source_node_id or 'P1'), c.expected_revision)
            if claim.status in m.INVALID:
                self.warnings.append(f'{claim.claim_id} is no longer current; retained historical status')
                return m.WriteResult(claim_ids=(claim.claim_id,))
            status = {'VERIFY': 'VERIFIED', 'SUPERSEDE': 'SUPERSEDED', 'INVALIDATE': 'INVALIDATED'}[action]
            target = None
            if action == 'SUPERSEDE':
                target = required(c.superseded_by_claim_id, 'superseded_by_claim_id')
                self.check_claims((target,), usable=True)
                if target == claim.claim_id:
                    self.warnings.append(f'{target} cannot supersede itself; claim unchanged')
                    return m.WriteResult(claim_ids=(target,))
            if status == 'VERIFIED' and claim.status == status:
                self.warnings.append(f'{claim.claim_id} already verified')
            else:
                self.change_claim_status(claim, status, target, c.rationale)
            ids = (claim.claim_id,)
        return m.WriteResult(claim_ids=ids, impacted_running_assignments=self.impacted())

    def digest(self):
        running = self.running()
        nodes = sorted(self.nodes.values(), key=lambda n: (-n.priority, int(n.node_id[1:])))
        active_routes = {a.approach_id: a for a in self.approaches.values() if a.status == 'ACTIVE'}
        active = set(active_routes.keys())
        route_kids_by_parent = defaultdict(list)
        for n in nodes:
            if n.parent_node_id and n.approach_id in active_routes:
                route_kids_by_parent[n.parent_node_id].append(n)
        parents = set()
        closable = set()
        empty_children_parents = set()
        for pid, kids in route_kids_by_parent.items():
            live_kids = [c for c in kids if c.status not in m.RETIRED]
            if not live_kids:
                empty_children_parents.add(pid)
                continue
            parents.add(pid)
            route = active_routes[kids[0].approach_id]
            if route.completion_rule == 'ANY_CHILD':
                if any(c.status == 'DONE' for c in live_kids):
                    closable.add(pid)
            elif all(c.status == 'DONE' for c in live_kids):
                closable.add(pid)
        threshold = self.charter.guardrails.max_attempts_before_circuit_break
        active_blockers = defaultdict(list)
        for e in sorted(self.edges.values(), key=lambda edge: int(edge.from_node_id[1:])):
            if e.relation == 'BLOCKS' and e.status == 'ACTIVE':
                active_blockers[e.to_node_id].append(e.from_node_id)
        running_ids = {r.node_id for r in running}
        track_rank_order = {'ACTIVE': 0, 'ACCEPTED': 1, 'ABANDONED': 2}
        ordered_tracks = sorted(self.tracks.values(), key=lambda tr: (track_rank_order.get(tr.status, 9), int(tr.track_id[1:])))
        track_order = {tr.track_id: idx for idx, tr in enumerate(ordered_tracks)}
        multi_track = len(ordered_tracks) > 1
        visible_pool = [
            n for n in nodes
            if (not n.parent_node_id or not n.approach_id or n.approach_id in active)
            and not any(self.node(k).status in m.TERMINAL for k in n.ancestor_path)
        ]
        def show_in_tree(n: m.Node) -> bool:
            if n.depth > 2:
                return False
            tr = self.tracks.get(n.track_id)
            if multi_track and tr and tr.status != 'ACTIVE' and n.depth > 0 and not n.needs_recheck and n.node_id not in running_ids:
                return False
            return True
        tree_candidates = [n for n in visible_pool if show_in_tree(n)]
        running_branches = {k for r in running for k in (*self.node(r.node_id).ancestor_path, r.node_id)}
        recheck_branches = {k for x in nodes if x.needs_recheck for k in (*x.ancestor_path, x.node_id)}
        def is_protected(n: m.Node) -> bool:
            return n.needs_recheck or n.awaiting_verification or n.node_id in running_branches or n.node_id in recheck_branches
        live_root_tracks = {n.track_id for n in tree_candidates if n.parent_node_id is None and n.status != 'CANCELLED'}
        folded_ids: set[str] = set()
        folded_done_by_parent: dict[str, int] = defaultdict(int)
        folded_cancelled_by_parent: dict[str, int] = defaultdict(int)
        folded_done_total = 0
        folded_cancelled_total = 0
        done_siblings: dict[str, list[m.Node]] = defaultdict(list)
        for n in tree_candidates:
            if is_protected(n):
                continue
            if n.status == 'CANCELLED':
                if n.parent_node_id is not None:
                    folded_ids.add(n.node_id)
                    folded_cancelled_by_parent[n.parent_node_id] += 1
                    folded_cancelled_total += 1
                elif n.track_id in live_root_tracks:
                    folded_ids.add(n.node_id)
                    folded_cancelled_total += 1
            elif n.parent_node_id is not None and n.status == 'DONE':
                done_siblings[n.parent_node_id].append(n)
        for pid, done_kids in done_siblings.items():
            if len(done_kids) >= 3:
                for c in done_kids:
                    folded_ids.add(c.node_id)
                folded_done_by_parent[pid] += len(done_kids)
                folded_done_total += len(done_kids)
        def brief(n):
            text = n.resolution_summary if n.status == 'DONE' and n.resolution_summary else n.statement
            blockers = unique(src for target in (*n.ancestor_path, n.node_id) for src in active_blockers.get(target, ()))[:4]
            return m.NodeBrief(n.node_id, n.parent_node_id, n.depth, n.status, n.priority, text[:96], n.owned_paths[:3],
                               revision=n.revision, needs_recheck=n.needs_recheck, awaiting_verification=n.awaiting_verification,
                               assignee_instance_id=n.assignee_instance_id, assignee_definition_id=n.assignee_definition_id,
                               can_close=n.status == 'DOING' and n.node_id in closable, blocked_by=blockers, track_id=n.track_id,
                               folded_done_children=folded_done_by_parent.get(n.node_id, 0),
                               folded_cancelled_children=folded_cancelled_by_parent.get(n.node_id, 0),
                               empty_children=n.status == 'DOING' and n.node_id in empty_children_parents and n.node_id not in running_ids)
        active_doing_leaves = [
            n for n in nodes
            if n.status == 'DOING'
            and n.node_id not in parents
            and not (n.node_id in empty_children_parents and n.node_id not in running_ids and not n.assignee_instance_id)
        ]
        busy = running_ids | {n.node_id for n in active_doing_leaves}
        unavailable = busy.copy()
        for e in self.edges.values():
            if e.relation == 'CONFLICTS_WITH' and e.status == 'ACTIVE':
                if e.from_node_id in busy:
                    unavailable.add(e.to_node_id)
                if e.to_node_id in busy:
                    unavailable.add(e.from_node_id)
        reserved_paths = unique((
            *(path for run in running if run.role == 'EXECUTE' for path in run.owned_paths),
            *(path for n in active_doing_leaves if n.node_id not in running_ids for path in n.owned_paths),
        ))
        ready = tuple(islice((brief(n) for n in sorted(nodes, key=lambda n: (track_order.get(n.track_id, 99), -n.priority, int(n.node_id[1:])))
                              if n.status == 'TODO' and n.node_id not in parents
                              and n.node_id not in unavailable and n.attempt_count < threshold
                              and self.tracks.get(n.track_id, m.TaskTrack('', '', '', ())).status == 'ACTIVE'
                              and not paths_overlap(n.owned_paths, reserved_paths)), 15))
        impacts = tuple(replace(i, invalid_claim_ids=i.invalid_claim_ids[:8], new_verified_claim_ids=i.new_verified_claim_ids[:8])
                        for i in self.impacted()[:m.MAX_PARALLEL_RUNS])
        pending_steer = tuple(islice((run_ref(r) for r in running if self.nodes[r.node_id].amended_event_seq > r.last_synced_event_seq), m.MAX_PARALLEL_RUNS))
        inbox = m.Inbox((), impacts, tuple(islice((n.node_id for n in nodes if n.attempt_count >= threshold and n.status not in m.TERMINAL), 15)), pending_steer)

        tree = tuple(islice((
            brief(n) for n in sorted(
                (n for n in tree_candidates if n.node_id not in folded_ids),
                key=lambda n: (n.status in m.RETIRED, track_order.get(n.track_id, 99), n.depth, int(n.node_id[1:])),
            )
        ), 24))
        def frontier_rank(n: m.Node):
            if n.node_id in running_ids or (n.status == 'DOING' and n.node_id not in parents):
                bucket = 0
            elif n.needs_recheck:
                bucket = 1
            elif n.status == 'BLOCKED':
                bucket = 2
            elif n.status == 'TODO' and n.node_id not in parents:
                bucket = 3
            else:
                bucket = 4
            return (bucket, track_order.get(n.track_id, 99), -n.priority, int(n.node_id[1:]))
        frontier_candidates = [
            n for n in visible_pool
            if n.depth > 2 and n.status not in m.TERMINAL
            and (not multi_track or self.tracks.get(n.track_id, m.TaskTrack('', '', '', ())).status == 'ACTIVE'
                 or n.needs_recheck or n.node_id in running_ids)
        ]
        frontier = tuple(islice((brief(n) for n in sorted(frontier_candidates, key=frontier_rank)), 12))
        shown_ids = {b.node_id for b in tree} | {b.node_id for b in frontier}
        active_pool = [n for n in visible_pool if n.status not in m.TERMINAL]
        truncated_node_count = sum(1 for n in active_pool if n.node_id not in shown_ids)

        track_briefs = tuple(
            m.TrackBrief(
                track_id=tr.track_id,
                title=tr.title[:80],
                objective=tr.objective[:120],
                status=tr.status,
                version=tr.version,
                acceptance_met=sum(i.status == 'MET' for i in tr.acceptance_criteria),
                acceptance_total=len(tr.acceptance_criteria),
                root_node_ids=self.root_nodes(tr.track_id),
                active_node_count=sum(1 for n in active_pool if n.track_id == tr.track_id),
                hidden_node_count=sum(1 for n in active_pool if n.track_id == tr.track_id and n.node_id not in shown_ids),
            )
            for tr in ordered_tracks
        )

        profiles = tuple(sorted(self.profiles.values(), key=lambda p: (p.updated_at, p.child_agent_instance_id), reverse=True)[:8])
        all_criteria = [(tr.track_id, i) for tr in ordered_tracks for i in tr.acceptance_criteria]
        unmet_acceptance = tuple(
            m.CriterionBrief(i.id, i.description[:96], tid, i.owner_node_id)
            for tid, i in all_criteria if i.status != 'MET'
        )[:12]
        hard_list = [f'{"[GLOBAL] " if multi_track else ""}{i.id}: {i.rule[:80]}'
                     for i in self.charter.global_invariants if i.severity == 'HARD']
        for tr in ordered_tracks:
            if multi_track and tr.status != 'ACTIVE':
                continue
            prefix = f'[{tr.track_id}] ' if multi_track else ''
            for i in tr.invariants:
                if i.severity == 'HARD':
                    hard_list.append(f'{prefix}{i.id}: {i.rule[:80]}' if multi_track else f'{i.id}: {i.rule[:88]}')
        hard_invariants = tuple(hard_list[:8])
        claim_rank = {'PITFALL': 0, 'DECISION': 1, 'FACT': 2}
        verified_claims = sorted(
            (c for c in self.claims.values() if c.status == 'VERIFIED' and c.claim_type in claim_rank),
            key=lambda c: (claim_rank[c.claim_type], -c.verified_seq, -int(c.claim_id[1:])),
        )[:12]
        active_claims = tuple(m.ClaimBrief(c.claim_id, c.claim_type, c.statement[:110], c.scope_tags[:3]) for c in verified_claims)
        return m.TurnDigest(self.charter.title[:120], self.charter.objective[:160], self.charter.version,
                            sum(i.status == 'MET' for _, i in all_criteria), len(all_criteria),
                            inbox, tuple(islice((n.node_id for n in nodes if n.needs_recheck), 15)),
                            tuple(islice((n.node_id for n in nodes if n.status == 'BLOCKED'), 15)), tree=tree, ready_candidates=ready,
                            running=tuple(run_ref(r) for r in running[:m.MAX_PARALLEL_RUNS]), running_total=len(running),
                            max_parallel_runs=self.charter.guardrails.max_parallel_runs, worker_profiles=profiles,
                            unmet_acceptance=unmet_acceptance, hard_invariants=hard_invariants, active_claims=active_claims,
                            tracks=track_briefs, frontier=frontier, truncated_node_count=truncated_node_count,
                            folded_done_count=folded_done_total, folded_cancelled_count=folded_cancelled_total)


def _format_dispatch_brief(n: m.NodeBrief) -> str:
    path_tag = f'[{",".join(n.owned_paths[:2])}]' if n.owned_paths else ''
    return f'{n.node_id}({n.statement[:28]}){path_tag}'


def _node_line_tags(n: m.NodeBrief, *, include_track: bool = False) -> list[str]:
    tags: list[str] = []
    if include_track:
        tags.append(n.track_id)
    tags.extend((n.status, f'r{n.revision}'))
    if n.blocked_by:
        tags.append('挡:' + ','.join(n.blocked_by[:3]))
    if n.needs_recheck:
        tags.append('需复核')
    if n.awaiting_verification:
        tags.append('待验收')
    if n.assignee_instance_id:
        tags.append('@' + n.assignee_instance_id)
    return tags


def render_digest(d: m.TurnDigest, awaiting: tuple[m.RunRef, ...]) -> m.TurnDigest:
    inbox = replace(d.inbox_alerts, awaiting_adjudication_or_released=awaiting)
    steer_ids = tuple(dict.fromkeys((
        *(i.assignment_id for i in inbox.impacted_running_assignments),
        *(r.assignment_id for r in inbox.pending_steer_assignments),
    )))
    header_lines = [
        f'# {d.title} · charter v{d.charter_version}', d.objective, f'Acceptance: {d.acceptance_met}/{d.acceptance_total}',
        f'In flight: {d.running_total if d.running_total is not None else len(d.running)}/{d.max_parallel_runs}',
        'Awaiting adjudication/released: ' + ', '.join(r.assignment_id for r in awaiting),
        'Steer: ' + ', '.join(steer_ids),
        'Circuit breakers: ' + ', '.join(inbox.circuit_breaker_nodes),
        'Recheck: ' + ', '.join(d.needs_recheck), 'Blocked: ' + ', '.join(d.blocked),
        'Worker affinity: ' + '; '.join(f'{p.child_agent_instance_id}: {",".join(p.recent_scope_tags[:3])}' for p in d.worker_profiles),
        'Dispatch: ' + ', '.join(_format_dispatch_brief(n) for n in d.ready_candidates),
    ]
    multi_track = len(d.tracks) > 1
    track_lines: list[str] = []
    if multi_track:
        track_lines.append('## Tracks')
        for tr in d.tracks:
            roots = ','.join(tr.root_node_ids[:4]) or '-'
            hidden = f' hidden={tr.hidden_node_count}' if tr.hidden_node_count else ''
            track_lines.append(
                f'- {tr.track_id} [{tr.status} v{tr.version}] {tr.title} '
                f'({tr.acceptance_met}/{tr.acceptance_total}, roots={roots}, active={tr.active_node_count}{hidden})'
            )
    tree_lines = ['## Tree (depth ≤ 2)']
    for n in d.tree:
        tags = _node_line_tags(n, include_track=multi_track and n.parent_node_id is None)
        fold_parts = []
        if n.folded_done_children:
            fold_parts.append(f'{n.folded_done_children}完成')
        if n.folded_cancelled_children:
            fold_parts.append(f'{n.folded_cancelled_children}取消')
        fold_suffix = f' (已折:{",".join(fold_parts)})' if fold_parts else ''
        state_suffix = ' [可收口]' if n.can_close else (' [子项已全取消]' if n.empty_children else '')
        tree_lines.append('  ' * n.depth + f'- {n.node_id} [{" ".join(tags)}] {n.statement}{fold_suffix}{state_suffix}')
    folded_parts: list[str] = []
    if d.folded_done_count:
        folded_parts.append(f'{d.folded_done_count} 个已完成')
    if d.folded_cancelled_count:
        folded_parts.append(f'{d.folded_cancelled_count} 个已取消')
    folded_hint_lines = (
        [f'… 已自动折叠 {"、".join(folded_parts)} 节点（状态变更时自动展开；完整列表可调 list_nodes / inspect_node）']
        if folded_parts else []
    )
    frontier_lines: list[str] = []
    if d.frontier:
        frontier_lines.append('## Deep Active Frontier (depth > 2)')
        for n in d.frontier:
            tags = _node_line_tags(n, include_track=False)
            frontier_lines.append(f'- [{n.track_id} d{n.depth}] {n.node_id} [{" ".join(tags)}] {n.statement}')
    core_lines = [*header_lines, *track_lines, *tree_lines]
    core_bytes = len('\n'.join(core_lines).encode('utf-8'))
    hint_reserve = 280 if (d.truncated_node_count > 0 or d.frontier or folded_hint_lines) else 32
    kept_frontier: list[str] = []
    trimmed_frontier = 0
    if frontier_lines:
        budget_for_frontier = max(0, 6000 - core_bytes - hint_reserve)
        f_title = frontier_lines[0]
        f_title_bytes = len((f_title + '\n').encode('utf-8'))
        if f_title_bytes < budget_for_frontier:
            used_f = f_title_bytes
            kept_frontier.append(f_title)
            for item_line in frontier_lines[1:]:
                lb = len((item_line + '\n').encode('utf-8'))
                if used_f + lb > budget_for_frontier:
                    trimmed_frontier += 1
                    continue
                kept_frontier.append(item_line)
                used_f += lb
            if len(kept_frontier) == 1:
                kept_frontier.clear()
                trimmed_frontier = len(d.frontier)
        else:
            trimmed_frontier = len(d.frontier)
    total_truncated = d.truncated_node_count + trimmed_frontier
    truncation_lines = (
        [f'… 另有 {total_truncated} 个活跃节点未展开；请调用 orchestration_get_digest(mode="inspect_node", node_id=...) 或 list_nodes(track_id=...) 下钻']
        if total_truncated > 0 else []
    )
    base_bytes = len('\n'.join((*core_lines, *kept_frontier, *truncation_lines, *folded_hint_lines)).encode('utf-8'))
    remaining = max(0, 6000 - base_bytes - 32)
    extra_sections: list[str] = []
    unmet_lines = tuple(
        f'- [{c.track_id}{"@" + c.owner_node_id if c.owner_node_id else ""}] {c.id}: {c.description}'
        if (multi_track or c.owner_node_id) else f'- {c.id}: {c.description}'
        for c in d.unmet_acceptance
    )
    section_groups = [
        ('## HARD Invariants', tuple(f'- {item}' for item in d.hard_invariants)),
        ('## Unmet Acceptance', unmet_lines),
        ('## Active Verified Claims', tuple(f'- {c.claim_id} [{c.claim_type}] {c.statement}' for c in d.active_claims)),
    ]
    for title, items in section_groups:
        if not items or remaining <= 0:
            continue
        title_bytes = len((title + '\n').encode('utf-8'))
        if title_bytes >= remaining:
            continue
        kept: list[str] = []
        used = title_bytes
        for line in items:
            line_bytes = len((line + '\n').encode('utf-8'))
            if used + line_bytes > remaining:
                break
            kept.append(line)
            used += line_bytes
        if kept:
            extra_sections.append(title)
            extra_sections.extend(kept)
            remaining -= used
    lines = [*header_lines, *track_lines, *extra_sections, *tree_lines, *kept_frontier, *truncation_lines, *folded_hint_lines]
    # UTF-8 byte ceiling is conservative even for byte-fallback tokenizers.
    text = '\n'.join(lines).encode('utf-8')[:6000].decode('utf-8', errors='ignore')
    return replace(d, inbox_alerts=inbox, digest_markdown=text)
