"""Xindan Zhang's Spring planner for one multicast session (Sections III and IV)."""

from __future__ import annotations

import heapq
import warnings
from collections import defaultdict
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from importlib import import_module

import numpy as np
from scipy import sparse
from scipy.optimize import Bounds, LinearConstraint, linprog, milp

Edge = tuple[int, int]
Edges = tuple[Edge, ...]
Capacities = dict[Edge, float]
COLUMN_TOL = 1e-9
VERIFY_TOL = 1e-6


@contextmanager
def _highs_options() -> Generator[dict[str, int]]:
    """Use one solver thread so independent networks can run side by side."""
    # SciPy warns when forwarding solver-specific settings to HiGHS.
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore", message=r"Unrecognized options detected: \{'threads'(: 1)?\}\."
        )
        yield {"threads": 1}


@dataclass(frozen=True)
class SteinerTree:
    weight: float
    edges: Edges


@dataclass(frozen=True)
class PricingResult:
    cost: float
    selected: np.ndarray


@dataclass(frozen=True)
class DecompResult:
    rho_cf: float
    trees: list[SteinerTree]
    realized: bool

    @property
    def rho_pack(self) -> float:
        return sum(tree.weight for tree in self.trees)


def _flow_balance(
    edges: Edges, source: int, terminals: Sequence[int]
) -> tuple[sparse.csr_matrix, np.ndarray]:
    """One flow per worker. The source supplies a unit and the worker consumes it."""
    nodes = sorted({source, *terminals, *(v for edge in edges for v in edge)})
    index = {node: i for i, node in enumerate(nodes)}
    incidence = np.zeros((len(nodes), len(edges)))
    for j, (u, v) in enumerate(edges):
        incidence[index[u], j] = 1
        incidence[index[v], j] = -1
    demand = np.zeros((len(terminals), len(nodes)))
    for i, worker in enumerate(terminals):
        demand[i, index[source]] = 1
        demand[i, index[worker]] = -1
    matrix = sparse.kron(sparse.eye(len(terminals)), incidence, format="csr")
    return matrix, demand.ravel()


def solve_edge_cflow(
    capacities: Capacities, source: int, terminals: Sequence[int]
) -> float:
    """Single-session form of solve_edge_cflow_multi. Return the common rate."""
    balance, demand = _flow_balance(tuple(capacities), source, terminals)
    # Variables are rho and each worker's conceptual flow. Eliminating the
    # shared load x_e from f_d(e) <= x_e <= c_e gives f_d(e) <= c_e for each d.
    n = balance.shape[1]
    bounds = [
        (0, 0 if v == source or u == terminal else cap)
        for terminal in terminals
        for (u, v), cap in capacities.items()
    ]
    with _highs_options() as options:
        result = linprog(
            np.r_[-1.0, np.zeros(n)],
            A_eq=sparse.hstack([-demand[:, None], balance]),
            b_eq=np.zeros(len(demand)),
            bounds=[(0, None), *bounds],
            method="highs",
            options=options,
        )
    if not result.success:
        raise RuntimeError(f"Conceptual flow failed. {result.message}")
    if result.x[0] <= 0:
        raise ValueError("The trainer cannot reach every worker.")
    return float(result.x[0])


def _extract_paths_from_arborescence(
    edges: Edges, source: int, terminals: Sequence[int], max_tree_hops: int | None
) -> Edges:
    """Keep exactly the edges on paths from the trainer to the workers."""
    parent = {v: u for u, v in edges}
    if source in parent or len(parent) != len(edges):
        raise ValueError(
            "The trainer must be the root and each child needs one parent."
        )
    used = set()
    for worker in terminals:
        v = worker
        hops = 0
        while v != source:
            if v not in parent or hops >= len(parent):
                raise ValueError(f"No path from the trainer to worker {worker}.")
            used.add((parent[v], v))
            v = parent[v]
            hops += 1
        if max_tree_hops is not None and hops > max_tree_hops:
            raise ValueError(f"Path to worker {worker} exceeds the hop limit.")
    return tuple(sorted(used))


def shortest_tree(
    costs: dict[Edge, float], source: int, terminals: Sequence[int]
) -> Edges | None:
    """Return the union of shortest paths if all workers are reachable."""
    neighbors: dict[int, list[tuple[int, float]]] = defaultdict(list)
    for (u, v), cost in costs.items():
        neighbors[u].append((v, cost))
    distance = {source: 0.0}
    parent = {}
    queue = [(0.0, source)]
    while queue:
        d, u = heapq.heappop(queue)
        if d > distance[u]:
            continue
        for v, cost in neighbors[u]:
            if d + cost < distance.get(v, np.inf):
                parent[v] = u
                distance[v] = d + cost
                heapq.heappush(queue, (d + cost, v))
    if not all(t in parent for t in terminals):
        return None
    edges = tuple((u, v) for v, u in parent.items())
    return _extract_paths_from_arborescence(edges, source, terminals, None)


def _seed_initial_columns(
    edges: Edges, source: int, terminals: Sequence[int], max_tree_hops: int | None
) -> list[Edges]:
    """Start with a shortest-hop tree and perturb edge costs for two more seeds."""
    columns = []
    rng = np.random.default_rng(42)
    for i in range(3):
        costs = {e: 1.0 + (rng.uniform(0, 0.3) if i else 0.0) for e in edges}
        tree = shortest_tree(costs, source, terminals)
        if tree is None:
            raise ValueError("The trainer cannot reach every worker.")
        if max_tree_hops is not None:
            try:
                _extract_paths_from_arborescence(tree, source, terminals, max_tree_hops)
            except ValueError:
                if i == 0:
                    raise
                continue
        if tree not in columns:
            columns.append(tree)
    return columns


def _pricing_constraints(
    edges: Edges, source: int, terminals: Sequence[int], max_tree_hops: int | None
) -> tuple[LinearConstraint, LinearConstraint]:
    """Build the directed Steiner integer program once, then change only its prices."""
    m, k = len(edges), len(terminals)
    balance, demand = _flow_balance(edges, source, terminals)
    # First m variables select edges. The remaining k*m carry unit flows.
    equality = sparse.hstack([sparse.csr_matrix((len(demand), m)), balance])
    # A worker's flow can only use selected edges.
    links = sparse.hstack([-sparse.vstack([sparse.eye(m)] * k), sparse.eye(k * m)])
    # The root has no parent. Every other vertex has at most one.
    nodes = sorted({v for _, v in edges})
    parents = np.array([[float(v == node) for _, v in edges] for node in nodes])
    inequalities = [
        links,
        sparse.hstack([parents, sparse.csr_matrix((len(nodes), k * m))]),
    ]
    limits = [np.zeros(k * m), np.array([float(node != source) for node in nodes])]
    if max_tree_hops is not None:
        lengths = sparse.kron(sparse.eye(k), np.ones((1, m)))
        inequalities.append(sparse.hstack([sparse.csr_matrix((k, m)), lengths]))
        limits.append(np.full(k, max_tree_hops))
    return (
        LinearConstraint(equality.tocsr(), demand, demand),
        LinearConstraint(
            sparse.vstack(inequalities, format="csr"), -np.inf, np.concatenate(limits)
        ),
    )


def _solve_steiner_arborescence_ilp(
    cost: np.ndarray,
    binary: np.ndarray,
    constraints: tuple[LinearConstraint, LinearConstraint],
) -> PricingResult:
    """Find a minimum-price tree with HiGHS. An incomplete solve cannot certify it."""
    with _highs_options() as options:
        result = milp(
            cost,
            integrality=binary,
            bounds=Bounds(0, 1),
            constraints=constraints,
            options={**options, "mip_rel_gap": 0.0},
        )
    if not result.success:
        raise RuntimeError(f"HiGHS pricing failed. {result.message}")
    return PricingResult(float(result.fun), result.x[binary] > 0.5)


def _solve_steiner_arborescence_gurobi(
    cost: np.ndarray,
    binary: np.ndarray,
    constraints: tuple[LinearConstraint, LinearConstraint],
) -> PricingResult:
    """Solve the same integer program with the licensed solver used in the paper."""
    try:
        gp = import_module("gurobipy")
    except ImportError as exc:
        raise RuntimeError("Install gurobipy and configure a Gurobi license.") from exc
    equality, inequality = constraints
    try:
        with gp.Env(params={"OutputFlag": 0}) as env, gp.Model(env=env) as model:
            model.Params.Threads = 1
            model.Params.MIPGap = 0
            model.Params.MIPGapAbs = 0
            x = model.addMVar(
                len(cost), ub=1, obj=cost, vtype=np.where(binary, "B", "C")
            )
            model.addMConstr(equality.A, x, "=", equality.ub)
            model.addMConstr(inequality.A, x, "<", inequality.ub)
            model.optimize()
            if model.Status != gp.GRB.OPTIMAL:
                raise RuntimeError(
                    f"Gurobi pricing stopped with status {model.Status}."
                )
            return PricingResult(float(model.ObjVal), x.X[binary] > 0.5)
    except gp.GurobiError as exc:
        raise RuntimeError(f"Gurobi pricing failed. {exc}") from exc


def _solve_final_decomposition_master(
    capacities: Capacities, columns: Sequence[Edges]
) -> tuple[np.ndarray, np.ndarray]:
    """Pack the trees under measured link capacities and return dual prices."""
    usage = np.zeros((len(capacities), len(columns)))
    index = {edge: i for i, edge in enumerate(capacities)}
    for j, tree in enumerate(columns):
        for edge in tree:
            usage[index[edge], j] = 1
    with _highs_options() as options:
        result = linprog(
            -np.ones(len(columns)),
            A_ub=usage,
            b_ub=list(capacities.values()),
            method="highs",
            options=options,
        )
    if not result.success:
        raise RuntimeError(f"Tree packing failed. {result.message}")
    # The LP minimizes negative throughput, so the dual prices change sign.
    return result.x, np.maximum(0.0, -result.ineqlin.marginals)


def column_generation_decompose(
    capacities: Capacities,
    source: int,
    terminals: Sequence[int],
    *,
    solver: str = "highs",
    max_tree_hops: int | None = None,
) -> list[SteinerTree]:
    """Add receiver-covering trees until exact pricing finds none below unit cost."""
    if max_tree_hops is not None and max_tree_hops < 1:
        raise ValueError("The hop limit must be positive.")
    if solver not in ("highs", "gurobi"):
        raise ValueError("Choose highs or gurobi for pricing.")
    edges = tuple(capacities)
    columns = _seed_initial_columns(edges, source, terminals, max_tree_hops)
    constraints = _pricing_constraints(edges, source, terminals, max_tree_hops)
    cost = np.zeros((len(terminals) + 1) * len(edges))
    binary = np.arange(len(cost)) < len(edges)
    for _ in range(500):
        weights, prices = _solve_final_decomposition_master(capacities, columns)
        cost[binary] = prices
        if solver == "highs":
            result = _solve_steiner_arborescence_ilp(cost, binary, constraints)
        else:
            result = _solve_steiner_arborescence_gurobi(cost, binary, constraints)
        if result.cost >= 1 - COLUMN_TOL:
            return [
                SteinerTree(float(w), tree)
                for w, tree in zip(weights, columns)
                if w > COLUMN_TOL
            ]
        selected = tuple(e for e, take in zip(edges, result.selected) if take)
        tree = _extract_paths_from_arborescence(
            selected, source, terminals, max_tree_hops
        )
        if tree in columns:
            raise RuntimeError("Pricing returned a duplicate improving tree.")
        columns.append(tree)
    raise RuntimeError("Column generation exceeded 500 iterations.")


def validate_tree(
    edges: Edges,
    capacities: Capacities,
    source: int,
    terminals: Sequence[int],
    max_tree_hops: int | None = None,
) -> None:
    if any(edge not in capacities for edge in edges):
        raise ValueError("Tree contains a missing link or an ineligible sender.")
    paths = _extract_paths_from_arborescence(edges, source, terminals, max_tree_hops)
    if paths != tuple(sorted(edges)):
        raise ValueError("Every edge must lie on a path to a worker.")


def verify_decomposition(
    trees: Sequence[SteinerTree],
    capacities: Capacities,
    source: int,
    terminals: Sequence[int],
    rho_cf: float,
    *,
    max_tree_hops: int | None = None,
) -> bool:
    """Check Eqs. 9 and 10. Return False for a feasible rate below the target."""
    if not trees:
        raise ValueError(
            "The packing has no trees with positive rates above tolerance."
        )
    loads: dict[Edge, float] = defaultdict(float)
    for tree in trees:
        validate_tree(tree.edges, capacities, source, terminals, max_tree_hops)
        if not np.isfinite(tree.weight) or tree.weight <= 0:
            raise ValueError("Each tree must have a positive finite rate.")
        for edge in tree.edges:
            loads[edge] += tree.weight
            if loads[edge] > capacities[edge] + VERIFY_TOL:
                raise ValueError(f"The tree family exceeds capacity on {edge}.")
    rate = sum(tree.weight for tree in trees)
    if rate > rho_cf + VERIFY_TOL:
        raise ValueError("The packed rate exceeds the conceptual-flow limit.")
    return abs(rate - rho_cf) <= VERIFY_TOL


def solve_and_decompose(
    capacities: Capacities,
    source: int,
    terminals: Sequence[int],
    *,
    solver: str = "highs",
    max_tree_hops: int | None = None,
) -> DecompResult:
    """Single-session form of solve_multi_session_and_decompose."""
    if not terminals or not capacities:
        raise ValueError("Planning needs at least one worker and one link.")
    target = solve_edge_cflow(capacities, source, terminals)
    trees = column_generation_decompose(
        capacities, source, terminals, solver=solver, max_tree_hops=max_tree_hops
    )
    realized = verify_decomposition(
        trees, capacities, source, terminals, target, max_tree_hops=max_tree_hops
    )
    return DecompResult(target, trees, realized)
