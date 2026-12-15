#!/usr/bin/env python3
"""Tables + PNG graphs from results/alarm_bench.csv   python3 bench/alarm_plot.py"""
import os, sys
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results")
src = os.path.join(R, "alarm_bench.csv")
if not os.path.exists(src): sys.exit("run `make alarm-bench` first")
d = pd.read_csv(src)
g = d.groupby(["config", "pending"]).mean(numeric_only=True).reset_index()
order = ["naive-1ms", "naive-10ms", "naive-100ms", "heap-thread", "timerfd", "timerfd+5ms-slack"]
order = [c for c in order if c in set(g["config"])]
g.round(3).to_csv(os.path.join(R, "alarm_summary.csv"), index=False)
pd.set_option("display.width", 200)
big = g["pending"].max()
print(g[g["pending"] == big][["config", "pending", "engine_cpu_pct", "wakeups_per_s", "avg_late_us", "p99_late_us", "rss_mb"]].round(2).to_string(index=False))

def line(metric, ylabel, title, fn, logy=True):
    fig, ax = plt.subplots(figsize=(7.5, 4.4))
    for c in order:
        s = g[g["config"] == c].sort_values("pending")
        ax.plot(s["pending"], s[metric].clip(lower=1e-3), marker="o", label=c)
    ax.set_xscale("log"); ax.set_xlabel("alarms waiting (pending)"); ax.set_ylabel(ylabel); ax.set_title(title)
    if logy: ax.set_yscale("log")
    ax.grid(alpha=.3, which="both"); ax.legend(fontsize=8)
    fig.tight_layout(); fig.savefig(os.path.join(R, fn), dpi=150); plt.close(fig)
line("engine_cpu_pct", "CPU of the waiting logic (% of one core, log)", "CPU cost vs number of pending alarms", "alarm_cpu.png")
line("wakeups_per_s", "wake-ups per second (log)", "Wake-ups per second", "alarm_wakeups.png")
line("avg_late_us", "average lateness (microseconds, log)", "How late alarms ring", "alarm_lateness.png")
