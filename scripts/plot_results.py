"""Turn results/runs.csv and results/timelines/ into figures and LaTeX tables.

    python scripts/plot_results.py                  # reads and writes results/

Writes
  results/figures/completion_time.{pdf,png}   dot plot: every run + mean, per scenario
  results/figures/retransmitted.{pdf,png}     dot plot: re-sent MiB per run + mean
  results/figures/progress.{pdf,png}          chunks done over time, failure runs vs baseline
  results/tables/runs.tex                     per-run table (completion time, re-sent bytes, hash)
  results/tables/checks.tex                   scenario-specific checks (resume, corruption, duplicates)
  results/tables/macros.tex                   \\newcommand numbers quoted in the report text
  results/tables/compare.tex                  with --compare DIR: mean times of two deployments
  results/summary.csv                         mean / std / min / max per scenario
"""

from __future__ import annotations

import argparse
import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
MiB = 1024 * 1024

# One accent hue (validated: >= 3:1 on white, inside the lightness band) + neutral ink.
ACCENT = "#2a78d6"
CONTEXT = "#c3c2b7"      # de-emphasised reference series (baseline runs)
INK = "#0b0b0b"
INK2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
AXIS = "#c3c2b7"
SURFACE = "#ffffff"

LABELS = {
    "baseline": "No failure (baseline)",
    "source_stop": "Source stopped at 50%",
    "source_kill": "Source killed at 50%",
    "source_stop_no_spare": "Source stopped, no spare (4 sources)",
    "downloader_restart": "Downloader restarted at 50%",
    "corrupt_peer": "One peer sends corrupt chunks",
    "duplicate": "Every request sent twice",
}
MACRO = {"baseline": "Baseline", "source_stop": "SourceStop", "source_kill": "SourceKill",
         "source_stop_no_spare": "SourceStopNoSpare",
         "downloader_restart": "DownloaderRestart", "corrupt_peer": "CorruptPeer", "duplicate": "Duplicate"}


def style() -> None:
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 9,
        "axes.edgecolor": AXIS, "axes.linewidth": 0.8, "axes.labelcolor": INK2,
        "axes.titlecolor": INK, "axes.titlesize": 9.5, "axes.titleweight": "bold",
        "xtick.color": MUTED, "ytick.color": INK2, "xtick.labelcolor": MUTED,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "grid.linestyle": "-",
        "axes.axisbelow": True, "figure.facecolor": SURFACE, "axes.facecolor": SURFACE,
        "savefig.bbox": "tight", "savefig.pad_inches": 0.05, "pdf.fonttype": 42,
        "lines.solid_capstyle": "round", "lines.solid_joinstyle": "round",
    })


def load(results: Path) -> dict[str, list[dict]]:
    groups: dict[str, list[dict]] = {}
    with open(results / "runs.csv") as f:
        for row in csv.DictReader(f):
            for k in ("wall_s", "retransmitted_bytes", "bytes_received", "chunks_resumed",
                      "refetched_saved_chunks", "corrupt_detected", "duplicates_ignored",
                      "duplicate_changed_chunks", "peer_duplicate_ids", "failed_requests",
                      "max_concurrent_requests", "trigger_s", "trigger_chunks"):
                row[k] = float(row[k]) if row.get(k) not in (None, "") else None
            groups.setdefault(row["scenario"], []).append(row)
    return {s: groups[s] for s in LABELS if s in groups}


def save(fig, out: Path, name: str) -> None:
    out.mkdir(parents=True, exist_ok=True)
    fig.savefig(out / f"{name}.pdf")
    fig.savefig(out / f"{name}.png", dpi=200)
    plt.close(fig)


def dot_plot(groups: list[tuple[str, list[float]]], xlabel: str, title: str, fmt, ref=None):
    """One row per scenario: every run as a dot, the mean as a short ink tick, mean labelled."""
    fig, ax = plt.subplots(figsize=(6.6, 0.42 * len(groups) + 1.0))
    n = len(groups)
    xmax = max(max(v) for _, v in groups) or 1.0
    for i, (_, values) in enumerate(groups):
        y = n - 1 - i
        offsets = [(k - (len(values) - 1) / 2) * 0.13 for k in range(len(values))]
        ax.scatter(values, [y + o for o in offsets], s=34, color=ACCENT, edgecolors=SURFACE,
                   linewidths=1.2, zorder=3)
        mean = statistics.mean(values)
        ax.plot([mean, mean], [y - 0.3, y + 0.3], color=INK, linewidth=1.6, zorder=4)
        ax.annotate(fmt(mean), xy=(max(values), y), xytext=(9, 0), textcoords="offset points",
                    va="center", color=INK2, fontsize=8.5)
    if ref is not None:
        x, text = ref
        ax.axvline(x, color=MUTED, linewidth=0.8, zorder=1)
        ax.annotate(text, xy=(x, n - 0.45), xytext=(4, 0), textcoords="offset points",
                    color=MUTED, fontsize=7.5, va="center")
    ax.set_yticks(range(n), [label for label, _ in reversed(groups)])
    ax.set_ylim(-0.6, n - 0.4)
    ax.set_xlim(0, xmax * 1.22)
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", length=0)
    ax.set_xlabel(xlabel)
    ax.set_title(title, loc="left")
    return fig


def read_timeline(path: Path) -> tuple[list[float], list[float]]:
    xs, ys = [], []
    with open(path) as f:
        for row in csv.DictReader(f):
            xs.append(float(row["seconds"]))
            ys.append(float(row["chunks_done"]))
    return xs, ys


def progress_plot(results: Path, groups: dict[str, list[dict]]):
    panels = [s for s in ("source_stop", "source_kill", "source_stop_no_spare", "downloader_restart")
              if s in groups]
    cols = 2 if len(panels) > 1 else 1
    rows_n = (len(panels) + cols - 1) // cols
    fig, axes = plt.subplots(rows_n, cols, figsize=(7.2, 2.55 * rows_n), sharey=True, sharex=True,
                             squeeze=False)
    axes = list(axes.flat)
    for extra in axes[len(panels):]:
        extra.set_visible(False)
    baseline = [results / "timelines" / f"baseline_{int(r['run'])}.csv" for r in groups.get("baseline", [])]
    n_chunks = int(float(next(iter(groups.values()))[0]["file_mib"]))   # 1 MiB chunks
    x_max = max(r["wall_s"] for s in panels + ["baseline"] for r in groups.get(s, []))
    for ax, scenario in zip(axes, panels):
        for path in baseline:
            if path.exists():
                ax.plot(*read_timeline(path), color=CONTEXT, linewidth=1.2, zorder=2)
        for r in groups[scenario]:
            path = results / "timelines" / f"{scenario}_{int(r['run'])}.csv"
            if path.exists():
                ax.plot(*read_timeline(path), color=ACCENT, linewidth=1.5, zorder=3)
            if r["trigger_s"]:
                ax.axvline(r["trigger_s"], color=INK2, linewidth=0.7, zorder=1)
        first = groups[scenario][0]
        if first["trigger_s"]:
            what = ("downloader killed" if scenario == "downloader_restart"
                    else f"{first['victim']} {'killed' if scenario == 'source_kill' else 'stopped'}")
            ax.annotate(what, xy=(first["trigger_s"], n_chunks * 0.97), xytext=(4, 0),
                        textcoords="offset points", color=INK2, fontsize=7.5, va="top")
        ax.set_title(LABELS[scenario], loc="left", fontsize=8.5)
        ax.set_ylim(0, n_chunks * 1.04)
        ax.set_xlim(0, x_max * 1.03)
    for i, ax in enumerate(axes[:len(panels)]):
        if i % cols == 0:
            ax.set_ylabel(f"chunks done (of {n_chunks})")
        if i >= len(panels) - cols:
            ax.set_xlabel("seconds since start")
    handles = [Line2D([], [], color=CONTEXT, linewidth=1.2, label="baseline runs"),
               Line2D([], [], color=ACCENT, linewidth=1.5, label="runs with the failure"),
               Line2D([], [], color=INK2, linewidth=0.7, label="failure injected")]
    fig.legend(handles=handles, loc="lower center", ncol=3, frameon=False, bbox_to_anchor=(0.5, 1.0),
               fontsize=8, labelcolor=INK2)
    fig.tight_layout()
    return fig


def mib(v: float) -> str:
    return f"{v / MiB:.2f}"


def tex_escape(s: str) -> str:
    return s.replace("%", r"\%").replace("_", r"\_")


def write_tables(groups: dict[str, list[dict]], out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    # Per-run table: the three metrics the specification asks for.
    lines = []
    for scenario, rows in groups.items():
        times = [r["wall_s"] for r in rows]
        for i, r in enumerate(rows):
            name = tex_escape(LABELS[scenario]) if i == 0 else ""
            victim = r["victim"] or "--"
            lines.append(f"{name} & {int(r['run'])} & {r['wall_s']:.2f} & {mib(r['retransmitted_bytes'])} & "
                         f"{victim} & {'yes' if r['hash_equal'] == 'True' else 'NO'} \\\\")
        sd = statistics.stdev(times) if len(times) > 1 else 0.0
        lines.append(f"\\rowcolor{{black!4}} & mean & {statistics.mean(times):.2f} $\\pm$ {sd:.2f} & "
                     f"{mib(statistics.mean(r['retransmitted_bytes'] for r in rows))} & & \\\\")
        lines.append("\\addlinespace[2pt]")
    head = ["\\begin{tabular}{@{}>{\\raggedright\\arraybackslash}p{4.3cm} c r r l c@{}}", "\\toprule",
            "\\textbf{Scenario} & \\textbf{Run} & \\textbf{Time (s)} & \\textbf{Re-sent (MiB)} & "
            "\\textbf{Victim} & \\textbf{SHA-256 equal} \\\\", "\\midrule"]
    (out / "runs.tex").write_text("\n".join(head + lines + ["\\bottomrule", "\\end{tabular}"]) + "\n")

    # Scenario-specific checks.
    checks = []
    for r in groups.get("downloader_restart", []):
        checks.append(f"Downloader restarted & {int(r['run'])} & {int(r['chunks_resumed'])} chunks resumed; "
                      f"{int(r['refetched_saved_chunks'])} saved chunks fetched again (target 0) \\\\")
    for r in groups.get("corrupt_peer", []):
        checks.append(f"Corrupt peer & {int(r['run'])} & {int(r['corrupt_detected'])} corrupt chunks detected; "
                      f"banned: {r['banned_sources'] or 'none'}; hash equal: {'yes' if r['hash_equal'] == 'True' else 'NO'} \\\\")
    for r in groups.get("duplicate", []):
        checks.append(f"Duplicates & {int(r['run'])} & {int(r['duplicates_ignored'])} duplicate replies ignored; "
                      f"{int(r['duplicate_changed_chunks'])} completed chunks changed (target 0); "
                      f"{int(r['peer_duplicate_ids'])} repeated IDs seen by peers \\\\")
    head = ["\\begin{tabularx}{\\linewidth}{@{}l c X@{}}", "\\toprule",
            "\\textbf{Scenario} & \\textbf{Run} & \\textbf{Result} \\\\", "\\midrule"]
    (out / "checks.tex").write_text("\n".join(head + checks + ["\\bottomrule", "\\end{tabularx}"]) + "\n")

    # Numbers quoted in the report text.
    macros = []
    all_rows = [r for rows in groups.values() for r in rows]
    for scenario, rows in groups.items():
        m = MACRO[scenario]
        times = [r["wall_s"] for r in rows]
        macros.append(f"\\newcommand{{\\Mean{m}}}{{{statistics.mean(times):.2f}}}")
        macros.append(f"\\newcommand{{\\Std{m}}}{{{(statistics.stdev(times) if len(times) > 1 else 0):.2f}}}")
        macros.append(f"\\newcommand{{\\Retrans{m}}}{{{mib(statistics.mean(r['retransmitted_bytes'] for r in rows))}}}")
        macros.append(f"\\newcommand{{\\Runs{m}}}{{{len(rows)}}}")
    if "baseline" in groups:
        base = statistics.mean(r["wall_s"] for r in groups["baseline"])
        for scenario in ("source_stop", "source_kill", "source_stop_no_spare", "downloader_restart",
                         "corrupt_peer", "duplicate"):
            if scenario in groups:
                d = statistics.mean(r["wall_s"] for r in groups[scenario]) - base
                macros.append(f"\\newcommand{{\\Delta{MACRO[scenario]}}}{{{d:+.2f}}}")
        file_mib = float(groups["baseline"][0]["file_mib"])
        macros.append(f"\\newcommand{{\\ThroughputBaseline}}{{{file_mib / base:.1f}}}")
        # time a worker spends per 1 MiB chunk, and how much of it is not transfer
        workers = max(r["max_concurrent_requests"] for r in groups["baseline"])
        per_chunk_ms = 1000 * base * workers / file_mib
        transfer_ms = 1000 / float(groups["baseline"][0]["rate_mibps"])
        macros.append(f"\\newcommand{{\\PerChunkMs}}{{{per_chunk_ms:.0f}}}")
        macros.append(f"\\newcommand{{\\TransferMs}}{{{transfer_ms:.1f}}}")
        macros.append(f"\\newcommand{{\\OverheadMs}}{{{per_chunk_ms - transfer_ms:.0f}}}")
    if "source_kill" in groups:
        macros.append(f"\\newcommand{{\\RetransKillMax}}{{{mib(max(r['retransmitted_bytes'] for r in groups['source_kill']))}}}")
        zero = sum(1 for r in groups["source_kill"] if r["retransmitted_bytes"] == 0)
        macros.append(f"\\newcommand{{\\KillZeroRuns}}{{{zero}}}")
    if "downloader_restart" in groups:
        rs = groups["downloader_restart"]
        macros.append(f"\\newcommand{{\\ResumedMin}}{{{int(min(r['chunks_resumed'] for r in rs))}}}")
        macros.append(f"\\newcommand{{\\RefetchedMax}}{{{int(max(r['refetched_saved_chunks'] for r in rs))}}}")
    if "corrupt_peer" in groups:
        macros.append(f"\\newcommand{{\\CorruptDetected}}{{{int(groups['corrupt_peer'][0]['corrupt_detected'])}}}")
    if "duplicate" in groups:
        d = groups["duplicate"]
        macros.append(f"\\newcommand{{\\DupIgnored}}{{{int(d[0]['duplicates_ignored'])}}}")
        macros.append(f"\\newcommand{{\\DupChangedMax}}{{{int(max(r['duplicate_changed_chunks'] for r in d))}}}")
    ok = sum(1 for r in all_rows if r["hash_equal"] == "True")
    indep = sum(1 for r in all_rows if r.get("independent_hash_ok") == "True")
    macros.append(f"\\newcommand{{\\HashOK}}{{{ok}}}")
    macros.append(f"\\newcommand{{\\IndependentOK}}{{{indep}}}")
    macros.append(f"\\newcommand{{\\TotalRuns}}{{{len(all_rows)}}}")
    macros.append(f"\\newcommand{{\\MaxConcurrent}}{{{int(max(r['max_concurrent_requests'] for r in all_rows))}}}")
    (out / "macros.tex").write_text("\n".join(macros) + "\n")


def write_summary(groups: dict[str, list[dict]], path: Path) -> None:
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["scenario", "runs", "mean_s", "std_s", "min_s", "max_s", "mean_retransmitted_mib", "all_hash_equal"])
        for scenario, rows in groups.items():
            t = [r["wall_s"] for r in rows]
            w.writerow([scenario, len(rows), f"{statistics.mean(t):.3f}",
                        f"{(statistics.stdev(t) if len(t) > 1 else 0):.3f}", f"{min(t):.3f}", f"{max(t):.3f}",
                        mib(statistics.mean(r["retransmitted_bytes"] for r in rows)),
                        all(r["hash_equal"] == "True" for r in rows)])


def write_comparison(groups: dict[str, list[dict]], other: dict[str, list[dict]], out: Path) -> None:
    """Mean completion time per scenario for two deployments of the same code."""
    mode = lambda g: next(iter(g.values()))[0]["mode"]                     # noqa: E731
    mean = lambda rows: statistics.mean(r["wall_s"] for r in rows)        # noqa: E731
    lines = ["\\begin{tabular}{@{}l r r r@{}}", "\\toprule",
             f"\\textbf{{Scenario}} & \\textbf{{{mode(groups).capitalize()} (s)}} & "
             f"\\textbf{{{mode(other).capitalize()} (s)}} & \\textbf{{Difference (s)}} \\\\", "\\midrule"]
    for scenario, rows in groups.items():
        if scenario in other:
            a, b = mean(rows), mean(other[scenario])
            lines.append(f"{tex_escape(LABELS[scenario])} & {a:.2f} & {b:.2f} & {a - b:+.2f} \\\\")
    lines += ["\\bottomrule", "\\end{tabular}"]
    (out / "compare.tex").write_text("\n".join(lines) + "\n")
    with open(out / "macros.tex", "a") as f:
        if "downloader_restart" in groups and "downloader_restart" in other:
            d = mean(groups["downloader_restart"]) - mean(other["downloader_restart"])
            f.write(f"\\newcommand{{\\RestartModeGap}}{{{d:.2f}}}\n")
        diffs = [abs(mean(rows) - mean(other[s])) for s, rows in groups.items()
                 if s in other and s != "downloader_restart"]
        f.write(f"\\newcommand{{\\MaxOtherModeGap}}{{{max(diffs):.2f}}}\n")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", type=Path, default=ROOT / "results")
    p.add_argument("--compare", type=Path, help="a second results folder (other deployment mode)")
    args = p.parse_args()
    style()
    groups = load(args.results)
    figs = args.results / "figures"

    save(dot_plot([(LABELS[s], [r["wall_s"] for r in rows]) for s, rows in groups.items()],
                  "completion time (s), including the final whole-file hash check",
                  "Completion time per scenario (dots: runs, tick: mean)",
                  lambda v: f"{v:.2f} s"), figs, "completion_time")

    retrans = [(LABELS[s], [r["retransmitted_bytes"] / MiB for r in rows])
               for s, rows in groups.items() if s != "duplicate"]
    save(dot_plot(retrans, "retransmitted bytes (MiB): received but not used",
                  "Retransmitted bytes per scenario (dots: runs, tick: mean)",
                  lambda v: f"{v:.2f} MiB", ref=(1.0, "1 chunk = 1 MiB")), figs, "retransmitted")

    save(progress_plot(args.results, groups), figs, "progress")
    write_tables(groups, args.results / "tables")
    write_summary(groups, args.results / "summary.csv")
    if args.compare:
        write_comparison(groups, load(args.compare), args.results / "tables")
    print(f"figures in {figs}, tables in {args.results / 'tables'}")


if __name__ == "__main__":
    main()
