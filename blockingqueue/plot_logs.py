#!/usr/bin/env python3

import argparse
import csv
import re
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

LOG_PATTERN = re.compile(
    r"\[(?P<ts>\d+)\]\s+\[len=(?P<queue_len>\d+)(?:\s*->\s*\w+)?\]\s+"
    r"(?P<role>Producer|Consumer):\s+Status:(?P<status>[^,]+),\s+"
    r"(?P<id_key>ProducerID|ConsumerID):(?P<worker_id>[^,]+)"
    r"(?:,\s+TaskID:(?P<task_id>\S+))?"
)

STYLES = {
    ("Producer", "Producing"): dict(marker="o", color="#4C78A8", label="Producer:Producing"),
    ("Producer", "Produced"): dict(marker="o", color="#72B7B2", label="Producer:Produced"),
    ("Consumer", "Processing"): dict(marker="s", color="#F58518", label="Consumer:Processing"),
    ("Consumer", "Completed"): dict(marker="s", color="#54A24B", label="Consumer:Completed"),
    ("Consumer", "Shutting Down"): dict(marker="x", color="#9E9E9E", label="Consumer:Shutting Down"),
}
DEFAULT_STYLE = dict(marker=".", color="#888888", label="Other")


def parse_events(log_path: Path):
    events = []
    for line in log_path.read_text().splitlines():
        match = LOG_PATTERN.search(line)
        if not match:
            continue

        data = match.groupdict()
        events.append(
            {
                "ts": int(data["ts"]),
                "queue_len": int(data["queue_len"]),
                "role": data["role"],
                "status": data["status"].strip(),
                "worker_id": data["worker_id"],
                "task_id": data.get("task_id"),
            }
        )

    return sorted(events, key=lambda event: event["ts"])


def add_relative_times(events):
    """Annotate events with relative times in ms and µs."""
    start_ts = events[0]["ts"]
    for event in events:
        delta_ns = event["ts"] - start_ts
        event["ms"] = delta_ns / 1_000_000.0
        event["us"] = delta_ns / 1_000.0


def build_task_timelines(events):
    """
    Aggregate per-task lifecycle timestamps.
    Returns a list sorted by produced time (or earliest seen), each item:
    {
        "task_id": str,
        "producing": float | None (µs),
        "produced": float | None (µs),
        "processing": float | None (µs),
        "completed": float | None (µs),
        "prod_wait_us": float | None,
        "wait_us": float | None,
        "proc_us": float | None,
        "total_us": float | None,  # produced -> completed
        "e2e_us": float | None,    # producing -> completed
    }
    """
    tasks = {}
    for event in events:
        task_id = event.get("task_id")
        if not task_id:
            continue

        entry = tasks.setdefault(
            task_id,
            {"task_id": task_id, "producing": None, "produced": None, "processing": None, "completed": None},
        )

        role_status = (event["role"], event["status"])
        ts_us = event.get("us")

        is_prod_start = role_status in {("Producer", "Producing"), ("Producer", "Preparing")}
        is_prod_done = role_status == ("Producer", "Produced")
        is_consume_start = role_status in {("Consumer", "Processing"), ("Consumer", "PickedUp")}
        is_consume_done = role_status == ("Consumer", "Completed")

        if is_prod_start and entry["producing"] is None:
            entry["producing"] = ts_us
        elif is_prod_done and entry["produced"] is None:
            entry["produced"] = ts_us
        elif is_consume_start and entry["processing"] is None:
            entry["processing"] = ts_us
        elif is_consume_done and entry["completed"] is None:
            entry["completed"] = ts_us

    timelines = []
    for entry in tasks.values():
        producing = entry["producing"]
        produced = entry["produced"]
        processing = entry["processing"]
        completed = entry["completed"]

        prod_wait_us = wait_us = proc_us = total_us = e2e_us = None
        if producing is not None and produced is not None:
            prod_wait_us = max(0.0, produced - producing)
        if produced is not None and processing is not None:
            wait_us = max(0.0, processing - produced)
        if processing is not None and completed is not None:
            proc_us = max(0.0, completed - processing)
        if produced is not None and completed is not None:
            total_us = max(0.0, completed - produced)
        if producing is not None and completed is not None:
            e2e_us = max(0.0, completed - producing)

        entry.update(
            {
                "prod_wait_us": prod_wait_us,
                "wait_us": wait_us,
                "proc_us": proc_us,
                "total_us": total_us,
                "e2e_us": e2e_us,
            }
        )

        # Sorting key: produced -> processing -> completed (first non-None)
        origin = produced
        if origin is None:
            origin = processing
        if origin is None:
            origin = completed
        entry["origin_us"] = origin if origin is not None else float("inf")

        timelines.append(entry)

    timelines.sort(key=lambda e: e["origin_us"])
    return timelines


def plot_queue_basic(events, output_path: Path):
    """Original step plot + scatter markers."""
    fig, ax = plt.subplots(figsize=(10, 6))

    times = [event["ms"] for event in events]
    queue_lengths = [event["queue_len"] for event in events]

    ax.step(times, queue_lengths, where="post", color="#333333", alpha=0.7, label="Queue length (logged)")

    for key, style in STYLES.items():
        subset = [event for event in events if (event["role"], event["status"]) == key]
        if not subset:
            continue
        ax.scatter(
            [event["ms"] for event in subset],
            [event["queue_len"] for event in subset],
            s=30,
            edgecolors="none",
            **style,
        )

    covered = set(STYLES)
    other_subset = [event for event in events if (event["role"], event["status"]) not in covered]
    if other_subset:
        ax.scatter(
            [event["ms"] for event in other_subset],
            [event["queue_len"] for event in other_subset],
            s=25,
            edgecolors="none",
            **DEFAULT_STYLE,
        )

    ax.set_title("Producer/Consumer queue activity (step + markers)")
    ax.set_xlabel("Time since first log (ms)")
    ax.set_ylabel("Queue length")
    ax.grid(True, linestyle="--", alpha=0.3)
    ax.legend(loc="upper right", fontsize="small")
    fig.tight_layout()
    fig.savefig(output_path, dpi=150)
    print(f"Saved plot to {output_path}")


def plot_queue_events(events, output_path: Path):
    """Two-pane view: queue length area + event raster by role/status."""
    fig, (ax_len, ax_evt) = plt.subplots(2, 1, figsize=(10, 8), sharex=True, height_ratios=[2, 1])

    times = [event["ms"] for event in events]
    queue_lengths = [event["queue_len"] for event in events]

    ax_len.fill_between(times, queue_lengths, step="post", color="#d0d0ff", alpha=0.6, label="Queue length")
    ax_len.step(times, queue_lengths, where="post", color="#3b3b8f", linewidth=1.4)
    ax_len.set_ylabel("Queue length")
    ax_len.grid(True, linestyle="--", alpha=0.3)
    ax_len.legend(loc="upper right", fontsize="small")

    # Event raster: map each (role, status) to a y row
    categories = [
        ("Producer", "Producing"),
        ("Producer", "Produced"),
        ("Consumer", "Processing"),
        ("Consumer", "Completed"),
        ("Consumer", "Shutting Down"),
    ]
    cat_to_y = {cat: idx for idx, cat in enumerate(categories)}
    for cat in categories:
        subset = [e for e in events if (e["role"], e["status"]) == cat]
        if not subset:
            continue
        style = STYLES.get(cat, DEFAULT_STYLE)
        ax_evt.scatter(
            [e["ms"] for e in subset],
            [cat_to_y[cat]] * len(subset),
            s=30,
            edgecolors="none",
            **style,
        )

    ax_evt.set_yticks(list(cat_to_y.values()))
    ax_evt.set_yticklabels([f"{r}:{s}" for r, s in categories])
    ax_evt.set_xlabel("Time since first log (ms)")
    ax_evt.set_ylabel("Events")
    ax_evt.grid(True, linestyle="--", alpha=0.3, axis="x")

    fig.suptitle("Producer/Consumer timeline (area + event raster)", y=0.98)
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(output_path, dpi=150)
    print(f"Saved plot to {output_path}")


def plot_queue_advanced(events, output_path: Path):
    """
    Three-panel view tailored for dense nano/microsecond logs:
    1) Queue length area/line
    2) Per-bin production vs completion counts (throughput)
    3) Cumulative produced vs completed
    """
    times_us = np.array([event["us"] for event in events])
    queue_lengths = np.array([event["queue_len"] for event in events])

    duration_us = times_us[-1] if len(times_us) else 0.0
    bin_count = min(120, max(20, len(events) // 2))
    bins = np.linspace(0, duration_us, bin_count + 1)

    produced_ts = [e["us"] for e in events if (e["role"], e["status"]) == ("Producer", "Produced")]
    completed_ts = [e["us"] for e in events if (e["role"], e["status"]) == ("Consumer", "Completed")]

    prod_hist, edges = np.histogram(produced_ts, bins=bins)
    comp_hist, _ = np.histogram(completed_ts, bins=bins)
    centers = (edges[1:] + edges[:-1]) / 2.0
    widths = np.diff(edges)

    # Cumulative series
    prod_cum_times = sorted(produced_ts)
    comp_cum_times = sorted(completed_ts)
    prod_cum = np.arange(1, len(prod_cum_times) + 1)
    comp_cum = np.arange(1, len(comp_cum_times) + 1)

    fig, (ax_len, ax_rate, ax_cum) = plt.subplots(
        3, 1, figsize=(11, 10), sharex=True, gridspec_kw={"height_ratios": [2, 1, 1]}
    )

    # Panel 1: queue length
    ax_len.fill_between(times_us, queue_lengths, step="post", color="#d0d8ff", alpha=0.65, label="Queue length")
    ax_len.step(times_us, queue_lengths, where="post", color="#1f3db3", linewidth=1.3)
    ax_len.set_ylabel("Queue length")
    ax_len.grid(True, linestyle="--", alpha=0.35)
    ax_len.legend(loc="upper right", fontsize="small")

    # Panel 2: throughput per bin
    ax_rate.bar(centers, prod_hist, width=widths, color="#4C78A8", alpha=0.75, label="Produced/bin", align="center")
    ax_rate.bar(
        centers,
        comp_hist,
        width=widths,
        color="#54A24B",
        alpha=0.75,
        label="Completed/bin",
        align="center",
        bottom=0,
    )
    ax_rate.set_ylabel("Events / bin")
    ax_rate.grid(True, linestyle="--", alpha=0.35)
    ax_rate.legend(loc="upper right", fontsize="small")

    # Panel 3: cumulative counts
    ax_cum.step(prod_cum_times, prod_cum, where="post", color="#4C78A8", label="Produced (cum)")
    ax_cum.step(comp_cum_times, comp_cum, where="post", color="#54A24B", label="Completed (cum)")
    ax_cum.set_ylabel("Cumulative")
    ax_cum.set_xlabel("Time since first log (µs)")
    ax_cum.grid(True, linestyle="--", alpha=0.35)
    ax_cum.legend(loc="lower right", fontsize="small")

    fig.suptitle("Producer/Consumer queue (microsecond-scale view)", y=0.98)
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(output_path, dpi=160)
    print(f"Saved plot to {output_path}")


def plot_task_lifecycle(events, output_path: Path):
    """
    Per-task lifecycle view (microsecond scale):
    - Gantt-style bars for waiting (produced->processing) and processing (processing->completed)
    - Histograms for wait and processing durations
    """
    timelines = build_task_timelines(events)
    if not timelines:
        raise ValueError("No task timelines could be built (no TaskID entries).")

    # Gantt-style timeline
    fig, (ax_gantt, ax_hist) = plt.subplots(
        2, 1, figsize=(12, 10), gridspec_kw={"height_ratios": [3, 1]}, sharex=False
    )

    y_positions = np.arange(len(timelines))
    label_added = {"wait": False, "proc": False}

    for y, entry in zip(y_positions, timelines):
        produced = entry["produced"]
        processing = entry["processing"]
        completed = entry["completed"]

        # Waiting segment
        if produced is not None and processing is not None:
            ax_gantt.hlines(
                y,
                xmin=produced,
                xmax=processing,
                colors="#4C78A8",
                linewidth=4,
                label="Waiting (produced→processing)" if not label_added["wait"] else None,
            )
            label_added["wait"] = True

        # Processing segment
        if processing is not None and completed is not None:
            ax_gantt.hlines(
                y,
                xmin=processing,
                xmax=completed,
                colors="#54A24B",
                linewidth=4,
                label="Processing (processing→completed)" if not label_added["proc"] else None,
            )
            label_added["proc"] = True

        # Markers
        if produced is not None:
            ax_gantt.scatter(produced, y, color="#2F4B7C", s=30, zorder=3)
        if processing is not None:
            ax_gantt.scatter(processing, y, color="#F58518", marker="D", s=40, zorder=3)
        if completed is not None:
            ax_gantt.scatter(completed, y, color="#54A24B", marker="s", s=40, zorder=3)

    ax_gantt.set_yticks(y_positions)
    ax_gantt.set_yticklabels([entry["task_id"] for entry in timelines], fontsize="small")
    ax_gantt.invert_yaxis()
    ax_gantt.set_xlabel("Time since first log (µs)")
    ax_gantt.set_title("Task lifecycle (produced → processing → completed)")
    ax_gantt.grid(True, linestyle="--", alpha=0.3, axis="x")
    ax_gantt.legend(loc="upper right", fontsize="small")

    # Duration histograms (ms for readability)
    wait_ms = [entry["wait_us"] / 1000.0 for entry in timelines if entry["wait_us"] is not None]
    proc_ms = [entry["proc_us"] / 1000.0 for entry in timelines if entry["proc_us"] is not None]

    bins = 20
    if wait_ms:
        ax_hist.hist(wait_ms, bins=bins, color="#4C78A8", alpha=0.7, label="Wait (produced→processing)")
    if proc_ms:
        ax_hist.hist(proc_ms, bins=bins, color="#54A24B", alpha=0.7, label="Processing (processing→completed)")

    ax_hist.set_xlabel("Duration (ms)")
    ax_hist.set_ylabel("Task count")
    ax_hist.grid(True, linestyle="--", alpha=0.3)
    ax_hist.legend(loc="upper right", fontsize="small")
    ax_hist.set_title("Duration distributions")

    fig.tight_layout()
    fig.savefig(output_path, dpi=160)
    print(f"Saved plot to {output_path}")


def export_task_table(events, output_path: Path):
    """
    Export per-task lifecycle table with key timestamps and waits.
    Columns:
        task_id,
        producer_start_us,
        produced_us,
        consumer_start_us,
        consumer_done_us,
        producer_wait_us,
        consumer_wait_us,
        processing_us,
        total_us,
        end_to_end_us
    """
    timelines = build_task_timelines(events)
    if not timelines:
        raise ValueError("No task timelines could be built (no TaskID entries).")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "task_id",
        "producer_start_us",
        "produced_us",
        "consumer_start_us",
        "consumer_done_us",
        "producer_wait_us",
        "consumer_wait_us",
        "processing_us",
        "total_us",
        "end_to_end_us",
    ]

    with output_path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for entry in timelines:
            row = {
                "task_id": entry["task_id"],
                "producer_start_us": entry.get("producing"),
                "produced_us": entry.get("produced"),
                "consumer_start_us": entry.get("processing"),
                "consumer_done_us": entry.get("completed"),
                "producer_wait_us": entry.get("prod_wait_us"),
                "consumer_wait_us": entry.get("wait_us"),
                "processing_us": entry.get("proc_us"),
                "total_us": entry.get("total_us"),
                "end_to_end_us": entry.get("e2e_us"),
            }
            writer.writerow(row)

    print(f"Saved task lifecycle table to {output_path}")


def export_task_markdown(events, output_path: Path):
    """
    Export per-task lifecycle data as a Markdown table.
    Columns mirror the CSV export.
    """
    timelines = build_task_timelines(events)
    if not timelines:
        raise ValueError("No task timelines could be built (no TaskID entries).")

    headers = [
        "task_id",
        "producer_start_us",
        "produced_us",
        "consumer_start_us",
        "consumer_done_us",
        "producer_wait_us",
        "consumer_wait_us",
        "processing_us",
        "total_us",
        "end_to_end_us",
    ]

    def fmt(val):
        if val is None:
            return ""
        try:
            num = float(val)
        except (TypeError, ValueError):
            return str(val)
        return f"{num:.0f} µs ({num/1000.0:.3f} ms)"

    lines = []
    lines.append("| " + " | ".join(headers) + " |")
    lines.append("|" + "|".join([" --- " for _ in headers]) + "|")

    for entry in timelines:
        row = [
            fmt(entry.get("task_id")),
            fmt(entry.get("producing")),
            fmt(entry.get("produced")),
            fmt(entry.get("processing")),
            fmt(entry.get("completed")),
            fmt(entry.get("prod_wait_us")),
            fmt(entry.get("wait_us")),
            fmt(entry.get("proc_us")),
            fmt(entry.get("total_us")),
            fmt(entry.get("e2e_us")),
        ]
        lines.append("| " + " | ".join(row) + " |")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines))
    print(f"Saved task lifecycle markdown table to {output_path}")


def plot_queue(events, output_path: Path, style: str = "basic"):
    if not events:
        raise ValueError("No events parsed from log file.")

    add_relative_times(events)

    if style == "events":
        plot_queue_events(events, output_path)
    elif style == "advanced":
        plot_queue_advanced(events, output_path)
    elif style == "lifecycle":
        plot_task_lifecycle(events, output_path)
    else:
        plot_queue_basic(events, output_path)


def main():
    parser = argparse.ArgumentParser(description="Plot producer/consumer queue logs.")
    parser.add_argument(
        "--style",
        choices=["basic", "events", "advanced", "lifecycle"],
        default="basic",
        help=(
            "Plot style: 'basic' step plot, 'events' area+raster, 'advanced' multi-panel microsecond view, "
            "or 'lifecycle' per-task timeline + duration histograms."
        ),
    )
    parser.add_argument(
        "--export-table",
        type=Path,
        help="Optional path to export per-task lifecycle table as CSV.",
    )
    parser.add_argument(
        "--export-md",
        type=Path,
        help="Optional path to export per-task lifecycle table as Markdown.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="Optional output path. Defaults next to logs.txt with style in the filename.",
    )
    args = parser.parse_args()

    log_path = Path(__file__).resolve().with_name("logs.txt")
    default_name = f"queue_length_{args.style}.png"
    output_path = args.output or log_path.with_name(default_name)

    events = parse_events(log_path)
    plot_queue(events, output_path, style=args.style)

    if args.export_table:
        export_task_table(events, args.export_table)
    if args.export_md:
        export_task_markdown(events, args.export_md)


if __name__ == "__main__":
    main()

