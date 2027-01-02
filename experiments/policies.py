from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Observation:
    now_ns: int
    durable: int
    processed: int
    published: int
    checkpointed: int
    oldest_pending_ns: int | None
    since_publish_ns: int
    process_ns_per_record: float = 5_000.0
    checkpoint_ns: float = 2_000_000.0
    publish_ns: float = 2_000_000.0


@dataclass(frozen=True)
class Decision:
    action: Literal["process", "checkpoint", "publish", "wait"]
    records: int = 0


@dataclass(frozen=True)
class Settings:
    visibility_ms: float = 200.0
    recovery_ms: float = 50.0
    max_replay_records: int = 4096
    replay_ns_per_record: float = 10_000.0


POLICIES = ("fixed-small", "fixed-balanced", "fixed-large", "independent", "joint")
FIXED = {
    "fixed-small": (128, 512, 256, 40.0),
    "fixed-balanced": (512, 2048, 1024, 80.0),
    "fixed-large": (1024, 4096, 4096, 160.0),
}


def decide(policy: str, observation: Observation, settings: Settings) -> Decision:
    if policy not in POLICIES:
        raise ValueError(f"Unknown policy: {policy}")
    unprocessed = observation.durable - observation.processed
    ready = observation.processed - observation.published
    replay = observation.processed - observation.checkpointed
    if policy in FIXED:
        batch, checkpoint_limit, publication_limit, interval_ms = FIXED[policy]
        if replay >= checkpoint_limit:
            return Decision("checkpoint")
        if ready and (ready >= publication_limit or observation.since_publish_ns >= interval_ms * 1e6):
            return Decision("publish")
        return Decision("process", min(batch, unprocessed)) if unprocessed else Decision("wait")
    batch = max(64, min(1024, int(2_000_000 / max(1.0, observation.process_ns_per_record))))
    checkpoint_limit = max(64, min(settings.max_replay_records, int(settings.recovery_ms * 1e6 / settings.replay_ns_per_record * 0.5)))
    pending_age = 0 if observation.oldest_pending_ns is None else max(0, observation.now_ns - observation.oldest_pending_ns)
    publication_due = bool(ready) and (ready >= 1024 or pending_age >= settings.visibility_ms * 1e6 * 0.5)
    checkpoint_due = replay >= checkpoint_limit
    if policy == "independent":
        if checkpoint_due:
            return Decision("checkpoint")
        if publication_due:
            return Decision("publish")
        return Decision("process", min(batch, unprocessed)) if unprocessed else Decision("wait")
    visibility_slack = settings.visibility_ms * 1e6 - pending_age
    checkpoint_cost = max(observation.checkpoint_ns, 1_000_000.0)
    publication_cost = max(observation.publish_ns, 1_000_000.0)
    if ready and (publication_due or visibility_slack <= checkpoint_cost + publication_cost + 1_000_000):
        return Decision("publish")
    if checkpoint_due:
        return Decision("checkpoint")
    if unprocessed:
        execution_slack = max(1.0, visibility_slack - publication_cost - 1_000_000)
        deadline_batch = max(1, int(execution_slack / max(observation.process_ns_per_record, 1.0)))
        replay_room = max(1, checkpoint_limit - replay)
        return Decision("process", min(batch, unprocessed, deadline_batch, replay_room))
    return Decision("wait")
