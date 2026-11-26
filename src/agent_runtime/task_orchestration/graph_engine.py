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
        self.nodes: dict[str, m.Node] = {}
        self.approaches: dict[str, m.Approach] = {}
        self.edges: dict[str, m.Edge] = {}
        self.claims: dict[str, m.Claim] = {}
        self.artifacts: dict[str, m.Artifact] = {}
        self.assignments: dict[str, m.Assignment] = {}
        self.profiles: dict[str, m.WorkerProfile] = {}
        self.counters: dict[str, int] = {}
        self.events: list[m.Event] = []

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
        if isinstance(command, m.CharterCommand):
            return self.manage_charter(command)
        if self.charter is None:
            raise ValueError('Initialize the task charter first')
        if isinstance(command, m.PlanCommand):
            previous = {nid: n.status for nid, n in self.nodes.items()}
            result = self.mutate_plan(command)
            self.recompute()
            changes = tuple(m.NodeStatusChange(nid, previous.get(nid), n.status) for nid, n in self.nodes.items()
                            if previous.get(nid) != n.status)
            return replace(result, status_changes=changes,
                           newly_ready_node_ids=tuple(c.node_id for c in changes if c.status == 'READY'),
                           newly_ready_to_close_node_ids=tuple(c.node_id for c in changes if c.status == 'READY_TO_CLOSE'))
        elif isinstance(command, m.BindCommand):
            result = self.bind(command)
        elif isinstance(command, m.AdjudicateCommand):
            result = self.adjudicate(command)
        else:
            raise TypeError('Unknown orchestration command')
        self.recompute()
        return result

    def manage_charter(self, c):
        old = self.charter
        if c.action not in {'INIT', 'AMEND'} or not c.in_scope or not c.acceptance_criteria:
            raise ValueError('A charter requires an action, scope and acceptance criteria')
        for text in (c.title, c.objective, c.rationale):
            required(text, 'charter text')
        g = c.guardrails
        if len(c.title) > m.MAX_CHARTER_TITLE:
            raise ValueError(f'Charter title exceeds {m.MAX_CHARTER_TITLE} characters')
        if not (1 <= g.max_parallel_runs <= m.MAX_PARALLEL_RUNS and 1 <= g.max_problem_depth <= m.MAX_PROBLEM_DEPTH
                and 1 <= g.max_attempts_before_circuit_break <= m.MAX_ATTEMPTS):
            raise ValueError('Invalid charter guardrails')
        if c.action == 'INIT' and old:
            raise ValueError('Charter exists; use AMEND')
        if c.action == 'AMEND' and not old:
            raise ValueError('Initialize the task charter first')
        for items in (c.acceptance_criteria, c.invariants):
            if len({item.id for item in items}) != len(items):
                raise ValueError('Duplicate charter item id')
        previous = {i.id: i for i in old.acceptance_criteria} if old else {}
        criteria = tuple(replace(i, status=previous[i.id].status, evidence_claim_ids=previous[i.id].evidence_claim_ids)
                         if i.id in previous and i.description == previous[i.id].description
                         else replace(i, status='UNMET', evidence_claim_ids=())
                         for i in c.acceptance_criteria)
        if old and (len(self.running()) > c.guardrails.max_parallel_runs or
                    any(n.depth > c.guardrails.max_problem_depth for n in self.nodes.values() if n.status not in m.RETIRED)):
            raise ValueError('Guardrails would exclude existing work')
        self.charter = m.TaskCharter(self.task_id, old.version + 1 if old else 1, c.title, c.objective, c.in_scope,
                                    c.out_of_scope, c.invariants, criteria, c.guardrails,
                                    old.created_at if old else self.now, self.now)
        if not old:
            root = self.allocate('P')
            self.nodes[root] = m.Node(root, None, None, 0, (), 'GOAL', c.objective, '', '', (), (), 100,
                                      'READY', self.now, self.now)
            self.new_approach(root, 'Default approach', 'ALL_CHILDREN')
        else:
            self.update_node('P1', statement=c.objective)
        self.event('CHARTER_AMENDED' if old else 'CHARTER_INIT', 'P1', c.rationale)
        return m.WriteResult(version=self.charter.version, node_ids=('P1',))

    def update_node(self, nid, **changes):
        self.nodes[nid] = replace(self.nodes[nid], updated_at=self.now, **changes)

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

    def route_children(self, nid, *, include_abandoned=False):
        route = self.active_approach(nid)
        excluded = {'MERGED'} if include_abandoned else m.RETIRED
        return [n for n in self.nodes.values() if route and n.parent_node_id == nid and n.approach_id == route.approach_id and n.status not in excluded]

    @staticmethod
    def can_close(rule, states):
        if not states:
            return False
        if rule == 'ALL_CHILDREN':
            return all(s == 'SOLVED' for s in states)
        return 'SOLVED' in states and not {'IN_PROGRESS', 'VERIFYING', 'NEEDS_RECHECK'}.intersection(states)

    def blocked_by_edge(self, node):
        branch = {*node.ancestor_path, node.node_id}
        return any(e.to_node_id in branch and e.relation == 'BLOCKS' and e.status == 'ACTIVE' for e in self.edges.values())

    def check_claims(self, ids, *, usable=False):
        for cid in ids:
            claim = lookup(self.claims, cid, 'claim')
            if usable and claim.status in m.INVALID:
                raise ValueError(f'{cid} is no longer a usable claim')

    def check_artifacts(self, ids):
        for fid in ids:
            lookup(self.artifacts, fid, 'artifact')

    def create_node(self, parent, draft, refs):
        if parent.status in m.TERMINAL or parent.depth + 1 > self.charter.guardrails.max_problem_depth:
            raise ValueError('Cannot add a child to a terminal node or exceed max_problem_depth')
        if any(r.node_id == parent.node_id for r in self.running()):
            raise ValueError('Settle or cancel the parent assignment before adding children')
        required(draft.statement, 'statement')
        self.check_claims(draft.assumed_claim_ids or (), usable=True)
        if draft.temp_ref is not None and (not draft.temp_ref.startswith('$') or len(draft.temp_ref) < 2 or draft.temp_ref in refs):
            raise ValueError('temp_ref must be a unique $name')
        route = self.active_approach(parent.node_id)
        aid = route.approach_id if route else self.new_approach(parent.node_id, 'Default approach', 'ALL_CHILDREN')
        nid = self.allocate('P')
        self.nodes[nid] = m.Node(nid, parent.node_id, aid, parent.depth + 1, parent.ancestor_path + (parent.node_id,),
                                 draft.kind or 'INVESTIGATION', draft.statement, draft.why_it_matters or '',
                                 draft.done_definition or '', draft.scope_tags or (), draft.owned_paths or (),
                                 draft.priority or 50, 'PENDING', self.now, self.now, assumed_claim_ids=draft.assumed_claim_ids or ())
        if draft.temp_ref:
            refs[draft.temp_ref] = nid
        return nid

    def cancel_run(self, run, reason):
        self.assignments[run.assignment_id] = replace(run, status='CANCELLED', outcome='CANCELLED',
                                                      result_summary=reason, finished_at=self.now, updated_at=self.now)
        self.event('RUN_CANCELLED', run.assignment_id, reason)

    def abandon(self, nid, reason):
        retired = set()
        for n in tuple(self.nodes.values()):
            if (n.node_id == nid or nid in n.ancestor_path) and n.status not in m.TERMINAL:
                self.update_node(n.node_id, status='ABANDONED', resolution_summary=reason)
                retired.add(n.node_id)
        for run in self.running():
            if run.node_id in retired:
                self.cancel_run(run, reason)
        for a in tuple(self.approaches.values()):
            if a.node_id in retired and a.status == 'ACTIVE':
                self.approaches[a.approach_id] = replace(a, status='ABANDONED', abandon_reason=reason, updated_at=self.now)

    def link(self, source, dest, relation, reason):
        if source.node_id == dest.node_id:
            raise ValueError('Self-edge is forbidden')
        if source.status in m.RETIRED or dest.status in m.RETIRED:
            raise ValueError('Cannot link retired nodes')
        status = 'SATISFIED' if relation == 'BLOCKS' and source.status == 'SOLVED' else 'ACTIVE'
        key = (source.node_id, dest.node_id, relation)
        existing = next((e for e in self.edges.values() if (e.from_node_id, e.to_node_id, e.relation) == key), None)
        eid = existing.edge_id if existing else self.allocate('E')
        self.edges[eid] = m.Edge(eid, *key, reason, status, existing.created_at if existing else self.now, self.now)
        return eid

    def merge(self, node, target):
        if node.node_id == target.node_id or node.status in m.TERMINAL or target.status in m.RETIRED:
            raise ValueError('Invalid merge endpoints')
        if not node.parent_node_id or node.node_id in target.ancestor_path:
            raise ValueError('Cannot merge the charter root or merge into a descendant')
        live_children = self.route_children(node.node_id)
        if any(r.node_id in {node.node_id, target.node_id} or node.node_id in self.node(r.node_id).ancestor_path for r in self.running()):
            raise ValueError('Cancel running work in the affected subtree before merging')
        if live_children:
            if target.status == 'SOLVED':
                raise ValueError('Reopen target before moving children into a solved node')
            route = self.active_approach(target.node_id)
            aid = route.approach_id if route else self.new_approach(target.node_id, 'Merged work', 'ALL_CHILDREN')
            moved = {n.node_id for n in live_children}
            for child in tuple(self.nodes.values()):
                if child.node_id not in moved and moved.isdisjoint(child.ancestor_path):
                    continue
                path = (*target.ancestor_path, target.node_id, *child.ancestor_path[node.depth + 1:])
                if len(path) > self.charter.guardrails.max_problem_depth:
                    raise ValueError('Merged subtree exceeds max_problem_depth')
                self.update_node(child.node_id, depth=len(path), ancestor_path=path,
                                 parent_node_id=target.node_id if child.node_id in moved else child.parent_node_id,
                                 approach_id=aid if child.node_id in moved else child.approach_id)
            old_route = self.active_approach(node.node_id)
            if old_route:
                self.approaches[old_route.approach_id] = replace(old_route, status='ABANDONED', abandon_reason='merged', updated_at=self.now)
        for e in tuple(self.edges.values()):
            if e.status != 'ACTIVE' or node.node_id not in (e.from_node_id, e.to_node_id):
                continue
            self.edges[e.edge_id] = replace(e, status='WAIVED', updated_at=self.now)
            source = target if e.from_node_id == node.node_id else self.node(e.from_node_id)
            dest = target if e.to_node_id == node.node_id else self.node(e.to_node_id)
            if source != dest:
                self.link(source, dest, e.relation, e.reason)
        self.update_node(node.node_id, status='MERGED', merged_into_node_id=target.node_id)

    def reopen(self, node):
        if node.status not in {'SOLVED', 'NEEDS_RECHECK', 'ABANDONED'}:
            raise ValueError('REOPEN requires a SOLVED, NEEDS_RECHECK or ABANDONED node')
        if any(self.node(k).status in m.RETIRED for k in node.ancestor_path):
            raise ValueError('Reopen retired ancestors first; merged ancestors cannot be reopened')
        if any(r.node_id == node.node_id for r in self.running()):
            raise ValueError('Settle or cancel the running assignment before REOPEN')
        if node.depth > self.charter.guardrails.max_problem_depth:
            raise ValueError('Reopened node exceeds max_problem_depth')
        chain = (node.node_id, *reversed(node.ancestor_path))
        self.update_node(node.node_id, status='READY', manual_block=False)
        for nid in chain[1:]:
            if self.node(nid).status == 'SOLVED':
                self.update_node(nid, status='IN_PROGRESS')
        for nid in chain:
            for a in tuple(self.approaches.values()):
                if a.node_id == nid and a.status == 'SUCCEEDED':
                    self.approaches[a.approach_id] = replace(a, status='ACTIVE', updated_at=self.now)
            self.dirty(self.unfreeze_downstream(nid))
        for nid in reversed(chain):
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
            if e.from_node_id == nid and e.relation == 'BLOCKS' and e.status == 'SATISFIED':
                self.edges[e.edge_id] = replace(e, status='ACTIVE', updated_at=self.now)
                targets.add(e.to_node_id)
        return [k for k in targets if self.node(k).status == 'SOLVED']

    def dirty(self, node_ids):
        pending, seen = deque(node_ids), set()
        while pending:
            nid = pending.popleft()
            n = self.node(nid)
            if nid in seen or n.status in m.RETIRED:
                continue
            seen.add(nid)
            self.update_node(nid, status='NEEDS_RECHECK')
            if n.status == 'SOLVED':
                for a in tuple(self.approaches.values()):
                    if a.node_id == nid and a.status == 'SUCCEEDED':
                        self.approaches[a.approach_id] = replace(a, status='ACTIVE', updated_at=self.now)
                pending.extend(self.unfreeze_downstream(nid))
            pending.extend(k for k in n.ancestor_path if self.node(k).status == 'SOLVED')

    def mutate_plan(self, command):
        if not 1 <= len(command.ops) <= 50:
            raise ValueError('ops must contain 1 to 50 mutations')
        required(command.rationale, 'rationale')
        refs, added, pitfalls, approaches, steer = {}, [], [], [], {}
        def node(key):
            return self.node(refs.get(key, key))
        for op in command.ops:
            kind = op.op_type
            if kind == 'CREATE':
                nid = self.create_node(node(op.parent_node_id), op, refs)
                added.append(nid)
            elif kind in {'LINK', 'UNLINK'}:
                if kind == 'UNLINK' and op.edge_id:
                    edge = lookup(self.edges, op.edge_id, 'edge')
                else:
                    source, dest = node(op.from_node_id), node(op.to_node_id)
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
                amended_live = False
                if kind == 'AMEND':
                    active = [r for r in self.running() if r.node_id == nid]
                    if active and not op.allow_amend_while_running:
                        raise ValueError('Set allow_amend_while_running to steer live work')
                    self.check_claims(op.assumed_claim_ids or (), usable=True)
                    changes = {f.name: getattr(op, f.name) for f in fields(m.NodeDraft)
                               if f.name != 'temp_ref' and getattr(op, f.name) is not None}
                    if active:
                        amended_live = True
                        other_exec_paths = tuple(
                            path for run in self.running() if run.node_id != nid and run.role == 'EXECUTE'
                            for path in run.owned_paths
                        )
                        for run in active:
                            new_paths = unique((*run.owned_paths, *op.owned_paths)) if op.owned_paths is not None else run.owned_paths
                            if op.owned_paths is not None and run.role == 'EXECUTE' and paths_overlap(new_paths, other_exec_paths):
                                raise ValueError('Conflict with running assignment owned_paths')
                            new_tags = unique((*run.watch_scope_tags, *op.scope_tags)) if op.scope_tags is not None else run.watch_scope_tags
                            if new_paths != run.owned_paths or new_tags != run.watch_scope_tags:
                                updated_run = replace(run, owned_paths=new_paths, watch_scope_tags=new_tags, updated_at=self.now)
                                self.assignments[run.assignment_id] = updated_run
                                run = updated_run
                            steer[run.assignment_id] = run_ref(run)
                    self.update_node(nid, **changes)
                elif kind in {'SPLIT', 'PIVOT_APPROACH'}:
                    if n.status in m.TERMINAL or any(r.node_id == nid for r in self.running()):
                        raise ValueError('Settle or reopen the node before changing approach')
                    route = self.active_approach(nid)
                    if kind == 'PIVOT_APPROACH':
                        reason = required(op.abandon_reason, 'abandon_reason')
                        if route:
                            self.approaches[route.approach_id] = replace(route, status='ABANDONED', abandon_reason=reason, updated_at=self.now)
                            for child in tuple(self.nodes.values()):
                                if child.approach_id == route.approach_id:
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
                    if n.status in m.TERMINAL or not n.parent_node_id:
                        raise ValueError('Cannot abandon terminal node or charter root')
                    self.abandon(nid, op.abandon_reason or command.rationale)
                elif kind == 'MERGE':
                    self.merge(n, node(op.target_node_id))
                elif kind == 'REOPEN':
                    self.reopen(n)
            event_seq = self.event(kind, nid, command.rationale)
            if kind == 'AMEND' and amended_live:
                self.update_node(nid, amended_event_seq=event_seq)
        return m.WriteResult(node_ids=tuple(added), approach_ids=tuple(approaches), claim_ids=tuple(pitfalls),
                             ref_map=refs, running_assignments_requiring_steer=tuple(steer.values()))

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
            if n.status != 'MERGED' and parent_route and n.approach_id == parent_route.approach_id:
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
                raise ValueError('Active BLOCKS would strand a dependent; UNLINK in the same batch')
            successors[e.from_node_id, 1].add((e.to_node_id, 0))
            blocked.add(e.to_node_id)
        for neighbors in successors.values():
            for target in neighbors:
                indegree[target] += 1
        queue = deque(k for k, d in indegree.items() if d == 0)
        visited = 0
        running = {r.node_id for r in self.running()}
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
            if n.status not in m.TERMINAL | {'NEEDS_RECHECK', 'VERIFYING'} and nid not in running:
                status = 'READY'
                if not blocked.isdisjoint((*n.ancestor_path, nid)) or n.manual_block:
                    status = 'BLOCKED'
                elif children[nid]:
                    states = [self.node(k).status for k in children[nid]]
                    route = active_routes[nid]
                    status = 'READY_TO_CLOSE' if self.can_close(route.completion_rule, states) else 'IN_PROGRESS'
                if status != n.status:
                    self.update_node(nid, status=status)

    def conflicts(self, nid, role, paths, running):
        others = {r.node_id for r in running}
        if nid in others:
            return True
        for e in self.edges.values():
            if e.relation == 'CONFLICTS_WITH' and e.status == 'ACTIVE':
                if e.from_node_id == nid and e.to_node_id in others or e.to_node_id == nid and e.from_node_id in others:
                    return True
        return role == 'EXECUTE' and any(paths_overlap(paths, r.owned_paths) for r in running if r.role == 'EXECUTE')

    def check_instance(self, run, instance):
        if not instance:
            return
        if any(r.assignment_id != run.assignment_id and r.child_agent_instance_id == instance for r in self.running()):
            raise ValueError('Instance already owns a running assignment')
        if run.role == 'VERIFY' and any(r.node_id == run.node_id and r.role == 'EXECUTE' and r.child_agent_instance_id == instance
                                        for r in self.assignments.values()):
            raise ValueError('VERIFY must be independent of every historical EXECUTE instance')

    def bind(self, c):
        self.check_claims(c.claim_ids, usable=True)
        self.check_artifacts(c.artifact_ids)
        if c.action == 'BIND':
            n = self.node(c.node_id)
            role = required(c.role, 'role')
            definition = required(c.agent_definition_id, 'agent_definition_id')
            if self.blocked_by_edge(n):
                raise ValueError('Unresolved blocking dependency')
            if role == 'EXECUTE' and (n.status not in {'READY', 'NEEDS_RECHECK'} or self.route_children(n.node_id)):
                raise ValueError('EXECUTE requires a READY or NEEDS_RECHECK leaf')
            if role == 'VERIFY' and n.status not in {'READY', 'VERIFYING'}:
                raise ValueError('VERIFY requires a READY or VERIFYING node')
            running = self.running()
            if len(running) >= self.charter.guardrails.max_parallel_runs:
                raise ValueError('max_parallel_runs reached')
            paths = unique((*n.owned_paths, *(c.owned_paths or ())))
            if self.conflicts(n.node_id, role, paths, running):
                raise ValueError('Conflict with running assignment (node or owned_paths)')
            claims = unique((*n.assumed_claim_ids, *c.claim_ids))
            self.check_claims(claims, usable=True)
            rid = self.allocate('R')
            tags = unique((*n.scope_tags, *c.watch_scope_tags))
            text = self.work_order(rid, n, role, claims, c.artifact_ids, paths, c.extra_instructions)
            run = m.Assignment(rid, n.node_id, c.child_agent_instance_id, definition, role, 'RUNNING', tags, claims,
                               c.artifact_ids, paths, text, self.watermark, None, '', '', self.now, None, self.now, self.actor)
            self.check_instance(run, c.child_agent_instance_id)
            self.update_node(n.node_id, status='IN_PROGRESS' if role == 'EXECUTE' else 'VERIFYING')
        else:
            run = lookup(self.assignments, c.assignment_id, 'assignment')
            if run.status != 'RUNNING' or run.owner_instance_id != self.actor:
                raise ValueError('Expected an owned RUNNING assignment')
            rid = run.assignment_id
            if c.action == 'ATTACH_INSTANCE':
                if run.child_agent_instance_id:
                    raise ValueError('Already attached')
                if c.agent_definition_id is not None and c.agent_definition_id != run.agent_definition_id:
                    raise ValueError('Worker definition mismatch')
                self.check_instance(run, required(c.child_agent_instance_id, 'child_agent_instance_id'))
                run = replace(run, child_agent_instance_id=c.child_agent_instance_id, updated_at=self.now)
            elif c.action == 'MARK_SYNCED':
                run = replace(run, last_synced_event_seq=self.watermark, injected_claim_ids=unique((*run.injected_claim_ids, *c.claim_ids)),
                              injected_artifact_ids=unique((*run.injected_artifact_ids, *c.artifact_ids)), updated_at=self.now)
            else:
                self.cancel_run(run, required(c.reason, 'reason'))
                if c.node_next_status == 'ABANDONED':
                    if not self.node(run.node_id).parent_node_id:
                        raise ValueError('Cannot abandon charter root')
                    self.abandon(run.node_id, c.reason)
                else:
                    self.update_node(run.node_id, status=c.node_next_status, manual_block=c.node_next_status == 'BLOCKED')
                return m.WriteResult(assignment_id=rid, assignment=self.assignments[rid])
        self.assignments[rid] = run
        self.event(c.action, rid, c.reason, (run.node_id,))
        return m.WriteResult(assignment_id=rid, assignment=run, work_order_markdown=run.work_order_markdown)

    def work_order(self, rid, n, role, claims, artifacts, paths, instructions):
        lines = [f'# 工单 {rid} · {n.node_id} · {role}', f'总目标：{self.charter.objective}',
                 '范围内：' + '；'.join(self.charter.in_scope), '范围外：' + '；'.join(self.charter.out_of_scope),
                 'HARD 红线：' + '；'.join(f'{i.id}: {i.rule}' for i in self.charter.invariants if i.severity == 'HARD'),
                 '祖先目标链：' + ' → '.join(f'{nid}: {self.node(nid).statement}' for nid in n.ancestor_path),
                 f'本节点：{n.statement}', f'原因：{n.why_it_matters}', f'完工标准：{n.done_definition}',
                 '验收项：' + '；'.join(f'{i.id}: {i.description} ({i.verification_method})' for i in self.charter.acceptance_criteria),
                 'owned_paths 写盘边界：' + (', '.join(paths) or '未指定；需写盘时先确认边界'), '## 注入结论与产物']
        for cid in claims:
            c = self.claims[cid]
            lines.append(f'- {cid} [{c.status}/{c.claim_type}] {c.statement}；依据：{c.rationale}；证据：{", ".join(c.evidence_artifact_ids)}')
        for fid in artifacts:
            a = self.artifacts[fid]
            lines.append(f'- {fid} [{a.kind}] {a.uri} — {a.summary}' + (f' ({a.checksum})' if a.checksum else ''))
        lines.extend(('## 工程记忆与知识同步',
                      '若修改源码：按项目约定同步 .agent/ 或 .arch-memory/ 与 codebase-rag。并行时勿越界写共享记忆，列出待汇总项交给 MEMORY_SYNC；只读任务不写盘。',
                      instructions, '## 交卷模板', f'工单/节点：{rid} / {n.node_id}',
                      '结论与完工标准覆盖：', '证据与产物（路径、命令、结果）：', '改动范围与记忆同步：', '遗留问题与建议裁决：'))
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

    def acceptance(self, ids, evidence):
        if not ids:
            return
        self.check_claims(evidence)
        verified = unique(i for i in evidence if self.claims[i].status == 'VERIFIED')
        if not verified or not set(ids) <= {item.id for item in self.charter.acceptance_criteria}:
            raise ValueError('Known acceptance criteria and VERIFIED claim evidence required')
        criteria = tuple(replace(i, status='MET', evidence_claim_ids=unique((*i.evidence_claim_ids, *verified)))
                         if i.id in ids else i for i in self.charter.acceptance_criteria)
        self.charter = replace(self.charter, acceptance_criteria=criteria, updated_at=self.now)

    def solve(self, nid, summary):
        self.update_node(nid, status='SOLVED', resolution_summary=summary, manual_block=False)
        route = self.active_approach(nid)
        if route:
            self.approaches[route.approach_id] = replace(route, status='SUCCEEDED', updated_at=self.now)
        for e in tuple(self.edges.values()):
            if e.from_node_id == nid and e.relation == 'BLOCKS' and e.status == 'ACTIVE':
                self.edges[e.edge_id] = replace(e, status='SATISFIED', updated_at=self.now)

    def adjudicate(self, c):
        if c.action == 'MANAGE_CLAIM':
            return self.manage_claim(c)
        if c.action == 'CLOSE_PARENT':
            n = self.node(c.node_id)
            route = self.active_approach(n.node_id)
            children = self.route_children(n.node_id, include_abandoned=True)
            root_children_solved = n.node_id == 'P1' and n.status == 'IN_PROGRESS' and children and all(ch.status == 'SOLVED' for ch in children)
            if not route or not children:
                raise ValueError(
                    f'Parent is not ready to close: {n.node_id} has no child nodes under its active approach '
                    '(conversational replies should not initialize a charter; orchestrated nodes must split into children or execute via BIND + SETTLE_ASSIGNMENT)'
                )
            if ((n.status != 'READY_TO_CLOSE' and not root_children_solved) or n.manual_block or self.blocked_by_edge(n)
                    or any(n.node_id in (*self.node(r.node_id).ancestor_path, r.node_id) for r in self.running())
                    or not self.can_close(route.completion_rule, [child.status for child in children])):
                raise ValueError(
                    f'Parent is not ready to close: {n.node_id} (status={n.status}) still has unconverged children, '
                    'active blocks, or running assignments'
                )
            if route.completion_rule == 'ANY_CHILD':
                for child in children:
                    if child.status != 'SOLVED':
                        self.abandon(child.node_id, 'sibling_satisfied_any_child')
            summary = required(c.resolution_summary, 'resolution_summary')
            promoted = unique(c.promoted_claim_ids)
            self.check_claims(promoted, usable=True)
            fids = self.record_artifacts(n.node_id, '', c.artifacts_to_record)
            recorded_cids = tuple(self.record_claim(item, n.node_id, None) for item in c.claims_to_record)
            evidence = unique((*promoted, *recorded_cids))
            self.acceptance(c.mark_acceptance_criteria_ids, evidence)
            self.update_node(n.node_id, output_claim_ids=unique((*self.node(n.node_id).output_claim_ids, *evidence)))
            self.solve(n.node_id, summary)
            self.event(c.action, n.node_id, summary, (*evidence, *fids))
            return m.WriteResult(node_ids=(n.node_id,), claim_ids=evidence, artifact_ids=tuple(fids),
                                 impacted_running_assignments=self.impacted())
        run = lookup(self.assignments, c.assignment_id, 'assignment')
        if run.status != 'RUNNING' or run.owner_instance_id != self.actor:
            raise ValueError('Expected an owned RUNNING assignment')
        verdict = required(c.verdict, 'verdict')
        if not run.child_agent_instance_id:
            raise ValueError('Attach the worker instance before settlement')
        n = self.node(run.node_id)
        fids = self.record_artifacts(n.node_id, run.assignment_id, c.artifacts_to_record)
        cids = tuple(self.record_claim(item, n.node_id, run.assignment_id) for item in c.claims_to_record)
        if verdict == 'REJECT_RETRY':
            required(c.reject_reason, 'reject_reason')
        summary = c.resolution_summary or (c.reject_reason if verdict == 'REJECT_RETRY' else '')
        self.assignments[run.assignment_id] = replace(run, status='ADJUDICATED', outcome=verdict, result_summary=summary,
                                                      reject_reason=c.reject_reason, updated_at=self.now, finished_at=self.now)
        if verdict == 'SOLVED':
            if self.blocked_by_edge(n):
                raise ValueError('Cannot settle a blocked node as SOLVED')
            self.solve(n.node_id, summary)
        else:
            status = {'VERIFYING': 'VERIFYING', 'BLOCKED': 'BLOCKED', 'PARTIAL': 'READY', 'REJECT_RETRY': 'READY'}[verdict]
            self.update_node(n.node_id, status=status, resolution_summary=summary, manual_block=verdict == 'BLOCKED',
                             attempt_count=n.attempt_count + int(verdict == 'REJECT_RETRY'))
        self.acceptance(c.mark_acceptance_criteria_ids, cids)
        p = self.profiles.get(run.child_agent_instance_id) or m.WorkerProfile(run.child_agent_instance_id, run.agent_definition_id)
        success, rejected = verdict in {'SOLVED', 'VERIFYING'}, verdict == 'REJECT_RETRY'
        self.profiles[p.child_agent_instance_id] = replace(p, completed_runs=p.completed_runs + success, rejected_runs=p.rejected_runs + rejected,
            consecutive_failures=0 if success else p.consecutive_failures + rejected, recent_node_ids=unique((n.node_id, *p.recent_node_ids))[:8],
            recent_scope_tags=unique((*n.scope_tags, *p.recent_scope_tags))[:12], updated_at=self.now)
        self.event(verdict, run.assignment_id, summary or c.reject_reason, (n.node_id, *cids, *fids))
        return m.WriteResult(assignment_id=run.assignment_id, assignment=self.assignments[run.assignment_id], claim_ids=cids, artifact_ids=tuple(fids),
                             impacted_running_assignments=self.impacted(), circuit_breaker_tripped=rejected and
                             self.node(n.node_id).attempt_count >= self.charter.guardrails.max_attempts_before_circuit_break)

    def manage_claim(self, c):
        action = required(c.claim_op, 'claim_op')
        if action == 'CREATE':
            nid = self.node(c.node_id or 'P1').node_id
            drafts = (c.claim,) if c.claim else c.claims_to_record
            if not drafts:
                raise ValueError('claim is required')
            ids = tuple(self.record_claim(draft, nid, None) for draft in drafts)
        else:
            claim = lookup(self.claims, c.claim_id, 'claim')
            if claim.status in m.INVALID:
                raise ValueError('Claim is no longer current')
            status = {'VERIFY': 'VERIFIED', 'SUPERSEDE': 'SUPERSEDED', 'INVALIDATE': 'INVALIDATED'}[action]
            target = None
            if action == 'SUPERSEDE':
                target = required(c.superseded_by_claim_id, 'superseded_by_claim_id')
                self.check_claims((target,), usable=True)
                if target == claim.claim_id:
                    raise ValueError('A claim cannot supersede itself')
            if status == 'VERIFIED' and claim.status == status:
                raise ValueError('Claim already verified')
            seq = self.event('CLAIM_' + status, claim.claim_id, c.rationale, (target,) if target else ())
            self.claims[claim.claim_id] = replace(claim, status=status, superseded_by_claim_id=target, updated_at=self.now,
                                                  verified_seq=seq if status == 'VERIFIED' else claim.verified_seq, status_event_seq=seq)
            if status in m.INVALID:
                self.dirty(n.node_id for n in self.nodes.values() if claim.claim_id in n.assumed_claim_ids)
                # Do not display MET if the last verified basis has been invalidated.
                criteria = tuple(replace(i, status='UNMET') if i.status == 'MET' and not any(
                    self.claims[cid].status == 'VERIFIED' for cid in i.evidence_claim_ids) else i for i in self.charter.acceptance_criteria)
                self.charter = replace(self.charter, acceptance_criteria=criteria, updated_at=self.now)
            ids = (claim.claim_id,)
        return m.WriteResult(claim_ids=ids, impacted_running_assignments=self.impacted())

    def digest(self):
        running = self.running()
        nodes = sorted(self.nodes.values(), key=lambda n: (-n.priority, int(n.node_id[1:])))
        active = {a.approach_id for a in self.approaches.values() if a.status == 'ACTIVE'}
        parents = {n.parent_node_id for n in nodes if n.approach_id in active and n.status not in m.RETIRED}
        threshold = self.charter.guardrails.max_attempts_before_circuit_break
        def brief(n):
            text = n.resolution_summary if n.status == 'SOLVED' and n.resolution_summary else n.statement
            return m.NodeBrief(n.node_id, n.parent_node_id, n.depth, n.status, n.priority, text[:96], n.owned_paths[:3])
        def queue(status):
            return tuple(islice((n.node_id for n in nodes if n.status == status), 15))
        busy = {r.node_id for r in running}
        unavailable = busy.copy()
        for e in self.edges.values():
            if e.relation == 'CONFLICTS_WITH' and e.status == 'ACTIVE':
                if e.from_node_id in busy:
                    unavailable.add(e.to_node_id)
                if e.to_node_id in busy:
                    unavailable.add(e.from_node_id)
        reserved_paths = tuple(path for run in running if run.role == 'EXECUTE' for path in run.owned_paths)
        ready = tuple(islice((brief(n) for n in nodes if n.status == 'READY' and n.node_id not in parents
                              and n.node_id not in unavailable and n.attempt_count < threshold
                              and not paths_overlap(n.owned_paths, reserved_paths)), 15))
        impacts = tuple(replace(i, invalid_claim_ids=i.invalid_claim_ids[:8], new_verified_claim_ids=i.new_verified_claim_ids[:8])
                        for i in self.impacted())
        pending_steer = tuple(run_ref(r) for r in running if self.nodes[r.node_id].amended_event_seq > r.last_synced_event_seq)
        inbox = m.Inbox((), impacts, tuple(islice((n.node_id for n in nodes if n.attempt_count >= threshold and n.status not in m.TERMINAL), 15)), pending_steer)
        tree = tuple(islice((brief(n) for n in sorted(nodes, key=lambda n: (n.depth, int(n.node_id[1:])))
                             if n.depth <= 2 and n.status not in m.RETIRED and (not n.approach_id or n.approach_id in active)
                             and not any(self.node(k).status in m.TERMINAL for k in n.ancestor_path)), 24))
        profiles = tuple(sorted(self.profiles.values(), key=lambda p: (p.updated_at, p.child_agent_instance_id), reverse=True)[:8])
        unmet_acceptance = tuple(m.CriterionBrief(i.id, i.description[:96]) for i in self.charter.acceptance_criteria if i.status != 'MET')[:12]
        hard_invariants = tuple(f'{i.id}: {i.rule[:88]}' for i in self.charter.invariants if i.severity == 'HARD')[:8]
        claim_rank = {'PITFALL': 0, 'DECISION': 1, 'FACT': 2}
        verified_claims = sorted(
            (c for c in self.claims.values() if c.status == 'VERIFIED' and c.claim_type in claim_rank),
            key=lambda c: (claim_rank[c.claim_type], -c.verified_seq, -int(c.claim_id[1:])),
        )[:12]
        active_claims = tuple(m.ClaimBrief(c.claim_id, c.claim_type, c.statement[:110], c.scope_tags[:3]) for c in verified_claims)
        return m.TurnDigest(self.charter.title[:120], self.charter.objective[:160], self.charter.version,
                            sum(i.status == 'MET' for i in self.charter.acceptance_criteria), len(self.charter.acceptance_criteria),
                            inbox, queue('NEEDS_RECHECK'), queue('BLOCKED'), queue('READY_TO_CLOSE'), tree, ready,
                            tuple(run_ref(r) for r in running), self.charter.guardrails.max_parallel_runs, profiles,
                            unmet_acceptance=unmet_acceptance, hard_invariants=hard_invariants, active_claims=active_claims)


def _format_dispatch_brief(n: m.NodeBrief) -> str:
    path_tag = f'[{",".join(n.owned_paths[:2])}]' if n.owned_paths else ''
    return f'{n.node_id}({n.statement[:28]}){path_tag}'


def render_digest(d: m.TurnDigest, awaiting: tuple[m.RunRef, ...]) -> m.TurnDigest:
    inbox = replace(d.inbox_alerts, awaiting_adjudication_or_released=awaiting)
    steer_ids = tuple(dict.fromkeys((
        *(i.assignment_id for i in inbox.impacted_running_assignments),
        *(r.assignment_id for r in inbox.pending_steer_assignments),
    )))
    header_lines = [
        f'# {d.title} · charter v{d.charter_version}', d.objective, f'Acceptance: {d.acceptance_met}/{d.acceptance_total}',
        f'In flight: {len(d.running)}/{d.max_parallel_runs}',
        'Awaiting adjudication/released: ' + ', '.join(r.assignment_id for r in awaiting),
        'Steer: ' + ', '.join(steer_ids),
        'Circuit breakers: ' + ', '.join(inbox.circuit_breaker_nodes),
        'Recheck: ' + ', '.join(d.needs_recheck), 'Blocked: ' + ', '.join(d.blocked), 'Close: ' + ', '.join(d.ready_to_close),
        'Worker affinity: ' + '; '.join(f'{p.child_agent_instance_id}: {",".join(p.recent_scope_tags[:3])}' for p in d.worker_profiles),
        'Dispatch: ' + ', '.join(_format_dispatch_brief(n) for n in d.ready_candidates),
    ]
    tree_lines = ['## Tree (depth ≤ 2)', *('  ' * n.depth + f'- {n.node_id} [{n.status}] {n.statement}' for n in d.tree)]
    # Reserve budget for header + tree first so supplemental whiteboard sections never crowd out the active tree.
    base_bytes = len('\n'.join((*header_lines, *tree_lines)).encode('utf-8'))
    remaining = max(0, 6000 - base_bytes - 32)
    extra_sections: list[str] = []
    section_groups = [
        ('## HARD Invariants', tuple(f'- {item}' for item in d.hard_invariants)),
        ('## Unmet Acceptance', tuple(f'- {c.id}: {c.description}' for c in d.unmet_acceptance)),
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
    lines = [*header_lines, *extra_sections, *tree_lines]
    # UTF-8 byte ceiling is conservative even for byte-fallback tokenizers.
    text = '\n'.join(lines).encode('utf-8')[:6000].decode('utf-8', errors='ignore')
    return replace(d, inbox_alerts=inbox, digest_markdown=text)
