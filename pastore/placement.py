"""Chooses the Ollama host for one run of a model from each host's models, loaded models and active runs (R25, D-041); says whether a CPU job fits a host's share for jobs (R36) and which hosts it may use, in what order (R37).

Depends on: pastore.spec (GIB, Host, Needs, WORKSTATION, idle_reason); pure code, no I/O and no clock.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from pastore.spec import GIB, WORKSTATION, Host, Needs, idle_reason


@dataclass(frozen=True)
class ModelFacts:
    """One model on one host: tag size, KV bytes per slot (None when unknown), loaded size (now, or as last seen at the host's own context)."""

    size: int
    kv_per_slot: int | None
    loaded: int | None = None


@dataclass(frozen=True)
class HostLoad:
    """One healthy host as placement sees it: its models, loaded models (size_vram) and one `held` entry per run.

    Every model name here, and the one passed to `place`, is in canonical form (spec.canonical_model).
    """

    host: Host
    models: Mapping[str, ModelFacts]
    resident: Mapping[str, int]
    held: tuple[str, ...]


def kv_bytes_per_slot(layers: int, kv_heads: int, head_dim: int, context: int) -> int:
    """KV cache bytes of one slot: 2 x layers x KV heads x head dim x context x 2 bytes (fp16)."""
    return 2 * layers * kv_heads * head_dim * context * 2


def base_need(size: int) -> int:
    """VRAM in bytes a model needs before its KV cache: size x 1.2 + 1 GiB (2**30 bytes), rounded up."""
    return -(-size * 6 // 5) + GIB


def need_bytes(facts: ModelFacts, parallel: int) -> int | None:
    """VRAM in bytes a model needs on a host: the loaded figure when there is one, else the estimate, None if KV is unknown."""
    if facts.loaded is not None:
        return facts.loaded
    if facts.kv_per_slot is None:
        return None
    return base_need(facts.size) + parallel * facts.kv_per_slot


def card_bytes(host: Host) -> int:
    """The host's usable VRAM in bytes: `vram_gib` as GiB, floored to whole bytes."""
    over, under = host.vram_gib.as_integer_ratio()  # a float product can overflow
    return over * GIB // under


def free_bytes(load: HostLoad) -> int:
    """Free VRAM in bytes: `vram_gib` as GiB minus the resident models' VRAM minus the need of held, not yet resident, models."""
    free = card_bytes(load.host) - sum(load.resident.values())
    for model in set(load.held).difference(load.resident):
        facts = load.models.get(model)
        need = None if facts is None else need_bytes(facts, load.host.parallel)
        if need is None:
            return 0
        free -= need
    return free


def _required(facts: ModelFacts, load: HostLoad) -> int:
    """VRAM in bytes to compare with the card (`vram_gib` as GiB): the need, or the base need when the KV size is unknown."""
    need = need_bytes(facts, load.host.parallel)
    return base_need(facts.size) if need is None else need


def _eligible(model: str, load: HostLoad) -> bool:
    """Whether the host has the model, a free slot, no run of it, and could ever fit it."""
    facts = load.models.get(model)
    if facts is None or len(load.held) >= load.host.max_models or model in load.held:
        return False
    if need_bytes(facts, load.host.parallel) is None and (load.resident or load.held):
        return False
    return _required(facts, load) <= card_bytes(load.host)


def _loaded_host(model: str, eligible: Sequence[HostLoad]) -> str | None:
    """The first eligible host where the model is already loaded: no free-VRAM check."""
    for load in eligible:
        if model in load.resident:
            return load.host.name
    return None


def _first_fit(model: str, eligible: Sequence[HostLoad]) -> str | None:
    """The first eligible host with free VRAM for the model, the workstation last."""
    ordered = [ld for ld in eligible if ld.host.name != WORKSTATION]
    ordered += [ld for ld in eligible if ld.host.name == WORKSTATION]
    for load in ordered:
        if _required(load.models[model], load) <= free_bytes(load):
            return load.host.name
    return None


def place(model: str, loads: Sequence[HostLoad]) -> str | None:
    """The host name for a run of `model`, or None when it fits nowhere (idle reason no-fit)."""
    eligible = [load for load in loads if _eligible(model, load)]
    loaded = _loaded_host(model, eligible)
    return _first_fit(model, eligible) if loaded is None else loaded


def over_share(host: Host, needs: Needs) -> bool:
    """True when a CPU job could never start on the host: alone it is over the host's share for jobs (R36)."""
    return needs.cpus > host.job_cpus or needs.mem_bytes > host.job_mem_gib * GIB


def job_hosts(hosts: Mapping[str, Host], only: Sequence[str] = ()) -> list[Host]:
    """The hosts a CPU job may run on, first choice first: every other host that has a share, in policy order, then the workstation; `only` (a task's `hosts`) narrows them (R37)."""
    away = [h for h in hosts.values() if h.name != WORKSTATION and h.job_cpus]
    return [h for h in (*away, hosts[WORKSTATION]) if not only or h.name in only]


def nowhere(hosts: Mapping[str, Host], needs: Needs, only: Sequence[str] = ()) -> str | None:
    """The hosts a CPU job may run on, as text, when it could never start on any of them (alone it is over each one's share, R36, R37); None when one could take it."""
    may = job_hosts(hosts, only)
    if any(not over_share(host, needs) for host in may):
        return None
    return " or ".join(host.name for host in may) or "a host it names"


def cpu_wait(
    host: Host, running: Sequence[Needs], needs: Needs, available: int, floor: int
) -> str | None:
    """Why a CPU job cannot start on the host now, or None when it can (R36).

    `no-fit`: with the running CPU jobs it would pass the host's share for jobs. `low-memory`: reserving its memory
    and theirs would leave under `floor` of the `available` bytes. A running job's memory is reserved in full, used
    or not, so the part it already uses is counted twice: the safe side.
    """
    cpus = needs.cpus + sum(n.cpus for n in running)
    mem = needs.mem_bytes + sum(n.mem_bytes for n in running)
    if cpus > host.job_cpus or mem > host.job_mem_gib * GIB:
        return idle_reason("no-fit")
    return idle_reason("low-memory") if available - mem < floor else None
