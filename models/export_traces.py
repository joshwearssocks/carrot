#!/usr/bin/env python3
"""Export raw PChecker traces as language-neutral Carrot trace fixtures."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parent
RAW = ROOT / "traces" / "raw"
OUT = ROOT / "traces"
SEED = 123

BASELINE = {
    "tcCodecTrace": ("tcCodecSelf", "codec", ["REQ-CODEC-001", "REQ-MAL-001"], 1),
    "tcRetryTrace": ("tcRetry", "retry", ["REQ-RETRY-001"], 1),
    "tcFanoutTrace": ("tcFanout3", "fanout3", ["REQ-MANY-001"], 4),
    "tcMalformedTrace": ("tcMalformedWire", "malformed", ["REQ-MAL-001"], 1),
}


def timestamp(value):
    return str(value)


def frame_json(frame):
    kinds = {0: "DATA", 1: "ACK", 2: "DISCOVERY"}
    result = {"kind": kinds[frame["kind"]]}
    for key, value in frame.items():
        if key == "kind":
            continue
        if key in ("originNs", "rxNs"):
            result[key] = timestamp(value)
        else:
            result[key] = value
    return result


def is_retry_payload(payload):
    return any(frame.get("retry", False) for frame in payload.get("frames", []))


def datagram_json(payload):
    result = {
        "batched": payload["batched"],
        "mtu": payload["mtu"],
        "frames": [frame_json(frame) for frame in payload.get("frames", [])],
    }
    if "bytes" in payload:
        result["wireBytes"] = payload["bytes"]
    return result


def convert_entry(entry, step):
    if entry.get("type") not in ("Announce", "SendEvent"):
        return None
    details = entry.get("details", {})
    name = details.get("event")
    payload = details.get("payload")
    event = {
        "step": step,
        "event": None,
        "logicalTime": timestamp(step),
    }

    if name == "eQueueMessage":
        event.update(
            event="QUEUE",
            details={
                "payload": payload["payload"],
                "originNs": timestamp(payload["originNs"]),
                "target": details.get("target"),
            },
        )
    elif name == "eFlush":
        event.update(event="FLUSH", details={"target": details.get("target")})
    elif name == "eSendFrames":
        event.update(
            event="RETRY" if is_retry_payload(payload) else "SEND",
            sender=payload["sender"],
            details={
                "broadcast": payload["broadcast"],
                "frames": [frame_json(frame) for frame in payload["frames"]],
            },
        )
    elif name == "eSendAck":
        event.update(
            event="ACK",
            sender=payload["receiver"],
            receiver=payload["origin"],
            frame=frame_json(payload),
        )
    elif name in ("eDatagramSent", "eWireDatagram", "eCodecTrace"):
        event.update(
            event="RETRY" if is_retry_payload(payload) else "DATAGRAM",
            datagram=datagram_json(payload),
        )
        if name == "eWireDatagram":
            event["details"] = {"target": details.get("target")}
    elif name == "eDelivered":
        event.update(
            event="DELIVER",
            sender=payload["sender"],
            receiver=payload["receiver"],
            details={
                "firstSequence": payload["firstSequence"],
                "lastSequence": payload["lastSequence"],
                "payload": payload["payload"],
                "originNs": timestamp(payload["originNs"]),
                "complete": payload["complete"],
            },
        )
    elif name == "eGapDetected":
        event.update(
            event="GAP",
            sender=payload["origin"],
            details={
                "firstMissing": payload["firstMissing"],
                "count": payload["count"],
            },
        )
    elif name == "eAckSent":
        event.update(
            event="GAP" if payload["skipped"] else "ACK",
            sender=payload["receiver"],
            receiver=payload["origin"],
            frame=frame_json(payload),
        )
    elif name == "eDiscoverySent":
        event.update(event="DISCOVERY", sender=payload["sender"], frame=frame_json(payload))
    elif name == "eFrameError":
        event.update(event="ERROR", sender=payload["origin"], details={"reason": payload["reason"]})
    elif name == "eRetryExhausted":
        event.update(event="ERROR", sender=payload["sender"], details={"sequence": payload["sequence"]})
    elif name == "eExpectDeliveries":
        event.update(event="EXPECT", details={"expectedDeliveries": payload})
    elif name == "eLatencySample":
        event.update(
            event="METRICS",
            details={
                "valid": payload["valid"],
                "value": payload["value"],
                "clockSync": payload["clockSync"],
            },
        )
    elif name == "eAllocateBuffer":
        event.update(event="BUFFER_ALLOCATE", details={"handle": payload["handle"]})
    elif name == "eBufferSendComplete":
        event.update(event="BUFFER_SEND_COMPLETE", details={"handle": payload})
    elif name == "eDownstreamStarted":
        event.update(event="BUFFER_DOWNSTREAM_START", details={"handle": payload})
    elif name == "eDmaComplete":
        event.update(event="BUFFER_DMA_COMPLETE", details={"handle": payload})
    elif name in ("eBufferRelease", "eBufferReleased"):
        event.update(event="BUFFER_RELEASE", details={"handle": payload})
    else:
        return None
    return event


def convert(raw_path):
    baseline, output_name, requirements, nodes = BASELINE[raw_path.stem]
    raw_entries = json.loads(raw_path.read_text())
    events = []
    for entry in raw_entries:
        event = convert_entry(entry, len(events))
        if event is not None:
            events.append(event)
    return {
        "schemaVersion": "0.1.0",
        "scenarioId": baseline,
        "requirementIds": requirements,
        "bounds": {
            "nodes": nodes,
            "maxSteps": 100000,
            "description": "Bounded PChecker baseline trace; see raw P trace for schedule details",
        },
        "schedule": {
            "strategy": "pchecker",
            "seed": SEED,
            "id": f"{raw_path.stem}-seed{SEED}",
        },
        "events": events,
    }, output_name


def run_p_checker():
    env = os.environ.copy()
    env["DOTNET_ROOT"] = str(Path.home() / ".dotnet")
    env["PATH"] = f"{Path.home() / '.dotnet' / 'tools'}:{env['PATH']}"
    for scenario in BASELINE:
        subprocess.run(
            [
                "p",
                "check",
                "./TraceGenerated/PChecker/net8.0/TraceModels.dll",
                "-tc",
                scenario,
                "-s",
                "1",
                "--seed",
                str(SEED),
            ],
            cwd=ROOT,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
            check=False,
        )
        shutil.copyfile(
            ROOT / "PCheckerOutput" / "BugFinding" / "TraceModels_0_0.trace.json",
            RAW / f"{scenario}.json",
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", action="store_true", help="regenerate raw traces with PChecker")
    args = parser.parse_args()
    RAW.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(parents=True, exist_ok=True)
    if args.run:
        run_p_checker()

    schema = json.loads((ROOT / "trace_schema.json").read_text())
    allowed_events = set(schema["$defs"]["event"]["properties"]["event"]["enum"])
    for raw_path in sorted(RAW.glob("tc*.json")):
        if raw_path.stem not in BASELINE:
            continue
        trace, output_name = convert(raw_path)
        for event in trace["events"]:
            assert event["event"] in allowed_events, event
        destination = OUT / f"{output_name}.json"
        destination.write_text(json.dumps(trace, indent=2) + "\n")
        print(destination)


if __name__ == "__main__":
    main()
