# Databricks notebook source
import hashlib
import json
from datetime import UTC, datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.window import Window

RUN_ID = uuid4().hex

SOURCE = "bankops.incidents.medallion_incident_registry"
TARGET = "bankops.incidents.incident_lifecycle_events"

def version(table):
    return spark.sql(
        f"DESCRIBE HISTORY {table} LIMIT 1"
    ).first()["version"]

source_version = version(SOURCE)

registry = spark.sql(
    f"SELECT * FROM {SOURCE} VERSION AS OF {source_version}"
)

latest = registry.orderBy(
    F.desc("detected_at"), F.desc("run_id")
).first()

assert latest is not None

DETECTION_RUN = latest["run_id"]

source_incidents = registry.filter(
    F.col("run_id") == DETECTION_RUN
).collect()

assert len(source_incidents) == len({
    row["incident_id"] for row in source_incidents
})

metadata = {
    row["incident_id"]: row.asDict()
    for row in source_incidents
}

states = {}
sequences = {}
events = []

def append_event(incident_id, destination, reason):
    previous = states.get(incident_id)
    sequence = sequences.get(incident_id, 0) + 1

    event_id = hashlib.sha256(
        f"{RUN_ID}|{incident_id}|{sequence}".encode()
    ).hexdigest()

    events.append((
        event_id,
        RUN_ID,
        incident_id,
        metadata[incident_id]["origin"],
        metadata[incident_id]["incident_type"],
        metadata[incident_id]["severity"],
        sequence,
        previous,
        destination,
        "LAB_OPERATOR",
        reason,
        datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S.%f"),
    ))

    states[incident_id] = destination
    sequences[incident_id] = sequence

for incident_id in metadata:
    append_event(
        incident_id,
        "OPEN",
        "Registered in synthetic lifecycle exercise",
    )

controlled = sorted(
    incident_id
    for incident_id, row in metadata.items()
    if row["origin"] == "CONTROLLED_TEST"
)

assert len(controlled) >= 3

print("Run ID:", RUN_ID)
print("Source detection run:", DETECTION_RUN)
print("Registered incidents:", len(metadata))
print("Controlled incidents:", len(controlled))
print("[PASS] Incident lifecycle initialized")

# COMMAND ----------

from collections import Counter

ALLOWED = {
    "OPEN": {"ACKNOWLEDGED"},
    "ACKNOWLEDGED": {"INVESTIGATING"},
    "INVESTIGATING": {"RESOLVED"},
    "RESOLVED": {"CLOSED", "REOPENED"},
    "REOPENED": {"ACKNOWLEDGED"},
    "CLOSED": set(),
}

rejected = []

def transition(incident_id, destination):
    current = states[incident_id]

    if destination not in ALLOWED[current]:
        raise ValueError(
            f"Invalid transition: {current} -> {destination}"
        )

    append_event(
        incident_id,
        destination,
        f"Simulated lifecycle transition to {destination}",
    )

def expect_rejection(incident_id, destination):
    before = states[incident_id]
    event_count = len(events)

    try:
        transition(incident_id, destination)
    except ValueError as error:
        rejected.append(str(error))
        print("[BLOCKED]", error)
    else:
        raise AssertionError("Invalid transition was accepted")

    assert states[incident_id] == before
    assert len(events) == event_count

first, second, third = controlled[:3]

# Experiment 1: Complete incident lifecycle

expect_rejection(first, "CLOSED")

transition(first, "ACKNOWLEDGED")

expect_rejection(first, "RESOLVED")

for status in ["INVESTIGATING", "RESOLVED", "CLOSED"]:
    transition(first, status)

expect_rejection(first, "RESOLVED")

# Experiment 2: Reopened incident

for status in [
    "ACKNOWLEDGED",
    "INVESTIGATING",
    "RESOLVED",
    "REOPENED",
    "ACKNOWLEDGED",
    "INVESTIGATING",
]:
    transition(second, status)

# Experiment 3: Acknowledged incident

transition(third, "ACKNOWLEDGED")

assert states[first] == "CLOSED"
assert states[second] == "INVESTIGATING"
assert states[third] == "ACKNOWLEDGED"
assert len(rejected) == 3

print("\nCURRENT STATE DISTRIBUTION")
print(json.dumps(dict(Counter(states.values())), indent=2))

print("[PASS] Incident state transitions")
print("[PASS] Invalid transitions blocked")
print("[PASS] Incident reopening validated")

# COMMAND ----------

schema = """
event_id STRING,
run_id STRING,
incident_id STRING,
origin STRING,
incident_type STRING,
severity STRING,
event_sequence INT,
previous_status STRING,
new_status STRING,
actor STRING,
reason STRING,
event_timestamp STRING
"""

event_df = (
    spark.createDataFrame(events, schema)
    .withColumn(
        "event_timestamp",
        F.col("event_timestamp").cast("timestamp"),
    )
)

event_df.createOrReplaceTempView("incoming_lifecycle_events")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
USING DELTA
AS SELECT * FROM incoming_lifecycle_events WHERE 1 = 0
""").collect()

def publish():
    spark.sql(f"""
        MERGE INTO {TARGET} AS target
        USING incoming_lifecycle_events AS source
        ON target.event_id = source.event_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

def ledger():
    return spark.table(TARGET).filter(F.col("run_id") == RUN_ID)

publish()
before_replay = ledger().count()

publish()
after_replay = ledger().count()

assert before_replay == after_replay == len(events)

duplicate_events = (
    ledger().groupBy("event_id").count()
    .filter(F.col("count") > 1).count()
)

assert duplicate_events == 0

assert ledger().exceptAll(event_df).count() == 0
assert event_df.exceptAll(ledger()).count() == 0

window = Window.partitionBy("incident_id").orderBy("event_sequence")

history = (
    ledger()
    .withColumn("prior_status", F.lag("new_status").over(window))
    .withColumn("prior_sequence", F.lag("event_sequence").over(window))
)

broken_chains = history.filter(
    ~F.col("previous_status").eqNullSafe(F.col("prior_status"))
    | (
        F.col("event_sequence")
        != F.coalesce(F.col("prior_sequence"), F.lit(0)) + 1
    )
).count()

assert broken_chains == 0

latest_window = Window.partitionBy("incident_id").orderBy(
    F.desc("event_sequence")
)

current = (
    ledger()
    .withColumn("rank", F.row_number().over(latest_window))
    .filter(F.col("rank") == 1)
    .drop("rank")
)

reconstructed = {
    row["incident_id"]: row["new_status"]
    for row in current.select("incident_id", "new_status").collect()
}

assert reconstructed == states

print("Persisted lifecycle events:", after_replay)
print("Duplicate events:", duplicate_events)
print("Broken audit chains:", broken_chains)
print("Replay events inserted:", after_replay - before_replay)

print("[PASS] Persistent lifecycle audit")
print("[PASS] Replay protection")
print("[PASS] Incident state reconstruction")

# COMMAND ----------

unchanged = version(SOURCE) == source_version
assert unchanged

distribution = dict(Counter(reconstructed.values()))

result = {
    "phase": "18.1-18.5",
    "run_id": RUN_ID,
    "detection_run_id": DETECTION_RUN,
    "registered_incidents": len(metadata),
    "lifecycle_events": after_replay,
    "valid_transitions": after_replay - len(metadata),
    "invalid_transitions_blocked": len(rejected),
    "closed_incidents": distribution.get("CLOSED", 0),
    "reopened_events": sum(
        event[8] == "REOPENED" for event in events
    ),
    "state_distribution": distribution,
    "duplicate_events": duplicate_events,
    "broken_audit_chains": broken_chains,
    "replay_events_inserted": after_replay - before_replay,
    "state_reconstruction": "PASS",
    "source_registry_unchanged": unchanged,
    "execution_mode": "CONTROLLED_SIMULATION",
    "lifecycle_table": TARGET,
    "status": "PASS",
}

path = (
    "/Volumes/bankops/incidents/evidence/"
    f"phase_18_lifecycle_{RUN_ID}.json"
)

dbutils.fs.put(path, json.dumps(result, indent=2), True)

print("=" * 60)
print("BANKOPS AI - INCIDENT LIFECYCLE MANAGEMENT")
print("=" * 60)
print(json.dumps(result, indent=2))
print("\nEvidence:", path)

display(
    current.select(
        "incident_type",
        "severity",
        "new_status",
        "event_sequence",
        "actor",
    )
)

print("[PASS] Incident lifecycle management")
print("[PASS] Invalid transition protection")
print("[PASS] Incident reopening")
print("[PASS] Persistent audit history")
print("[PASS] Replay protection")
print("[PASS] Original incident registry preserved")
print("[PASS] Phase 18.1-18.5 completed")

# COMMAND ----------
