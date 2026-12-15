#!/usr/bin/env python3
"""Aggregate results/bench.csv and results/ablation.csv into tables + PNG graphs.
Usage: python3 bench/plot.py            (writes into results/)"""
import os, sys
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

R = os.path.join(os.path.dirname(__file__), "..", "results")
ORDER = ["v1_fork", "v2_thread", "v3_pool", "v4_epoll", "v5_optimized", "v5_optimized+keepalive", "v6_hybrid", "v6_hybrid+keepalive"]

def agg(df, keys, cols):
    g = df.groupby(keys)[cols].agg(["mean", "std"]).fillna(0)
    g.columns = [f"{a}_{b}" for a, b in g.columns]
    return g.reset_index()

bench = os.path.join(R, "bench.csv")
if os.path.exists(bench):
    df = pd.read_csv(bench)
    cols = ["rps", "mbps", "avg_ms", "p50_ms", "p99_ms", "errors"]
    a = agg(df, ["version", "file", "conns"], cols)
    a["version"] = pd.Categorical(a["version"], [v for v in ORDER if v in set(a["version"])], ordered=True)
    a = a.sort_values(["file", "conns", "version"])
    a.round(2).to_csv(os.path.join(R, "bench_summary.csv"), index=False)
    print(a[["version", "file", "conns", "rps_mean", "rps_std", "p99_ms_mean", "errors_mean"]].round(1).to_string(index=False))

    for f in sorted(a["file"].unique()):
        sub = a[a["file"] == f]
        # 1. throughput vs concurrency
        fig, ax = plt.subplots(figsize=(7, 4.2))
        for v in sub["version"].cat.categories:
            s = sub[sub["version"] == v].sort_values("conns")
            if len(s): ax.errorbar(s["conns"], s["rps_mean"], yerr=s["rps_std"], marker="o", capsize=3, label=v)
        ax.set_xscale("log"); ax.set_xlabel("concurrent connections"); ax.set_ylabel("requests / second")
        ax.set_title(f"Throughput vs concurrency ({f})"); ax.grid(alpha=.3); ax.legend(fontsize=8)
        fig.tight_layout(); fig.savefig(os.path.join(R, f"throughput_{f}.png"), dpi=150); plt.close(fig)
        # 2. p99 latency vs concurrency
        fig, ax = plt.subplots(figsize=(7, 4.2))
        for v in sub["version"].cat.categories:
            s = sub[sub["version"] == v].sort_values("conns")
            if len(s): ax.plot(s["conns"], s["p99_ms_mean"], marker="o", label=v)
        ax.set_xscale("log"); ax.set_yscale("log"); ax.set_xlabel("concurrent connections"); ax.set_ylabel("p99 latency (ms)")
        ax.set_title(f"Tail latency vs concurrency ({f})"); ax.grid(alpha=.3, which="both"); ax.legend(fontsize=8)
        fig.tight_layout(); fig.savefig(os.path.join(R, f"latency_p99_{f}.png"), dpi=150); plt.close(fig)
    # 3. bar chart at the highest common concurrency, small file
    f0 = "1k.html" if "1k.html" in set(a["file"]) else a["file"].iloc[0]
    sub = a[(a["file"] == f0)]
    c0 = 100 if 100 in set(sub["conns"]) else sub["conns"].max()
    s = sub[sub["conns"] == c0].sort_values("version")
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    ax.bar(s["version"].astype(str), s["rps_mean"], yerr=s["rps_std"], capsize=4)
    ax.set_ylabel("requests / second"); ax.set_title(f"Version comparison: {f0}, {c0} connections")
    plt.setp(ax.get_xticklabels(), rotation=20, ha="right"); ax.grid(axis="y", alpha=.3)
    fig.tight_layout(); fig.savefig(os.path.join(R, "versions_bar.png"), dpi=150); plt.close(fig)

abl = os.path.join(R, "ablation.csv")
if os.path.exists(abl):
    d = pd.read_csv(abl)
    a = agg(d, ["step"], ["rps", "p99_ms", "avg_ms"])
    base = a["rps_mean"].iloc[0]
    a["speedup_vs_baseline"] = (a["rps_mean"] / base).round(2)
    a["gain_vs_prev_%"] = (a["rps_mean"].pct_change() * 100).round(1)
    a.round(2).to_csv(os.path.join(R, "ablation_summary.csv"), index=False)
    print(a[["step", "rps_mean", "rps_std", "p99_ms_mean", "speedup_vs_baseline", "gain_vs_prev_%"]].round(1).to_string(index=False))
    fig, ax = plt.subplots(figsize=(8, 4.4))
    ax.bar(a["step"], a["rps_mean"], yerr=a["rps_std"], capsize=4)
    ax.set_ylabel("requests / second"); ax.set_title("Cumulative optimisation ablation (each step adds one change)")
    plt.setp(ax.get_xticklabels(), rotation=25, ha="right"); ax.grid(axis="y", alpha=.3)
    fig.tight_layout(); fig.savefig(os.path.join(R, "ablation.png"), dpi=150); plt.close(fig)
sc = os.path.join(R, "scaling.csv")
if os.path.exists(sc):
    d = pd.read_csv(sc)
    a = agg(d, ["procs", "threads", "total_workers"], ["rps", "p99_ms"]).sort_values(["total_workers", "procs"])
    a["topology"] = a["procs"].astype(str) + " proc x " + a["threads"].astype(str) + " thr"
    base = a.loc[a["total_workers"].idxmin(), "rps_mean"]
    a["speedup"] = (a["rps_mean"] / base).round(2)
    a["efficiency_%"] = (a["rps_mean"] / base / a["total_workers"] * 100).round(1)
    a.round(2).to_csv(os.path.join(R, "scaling_summary.csv"), index=False)
    print(a[["topology", "total_workers", "rps_mean", "rps_std", "speedup", "efficiency_%"]].round(1).to_string(index=False))
    fig, ax = plt.subplots(figsize=(9, 4.4))
    ax.bar(a["topology"], a["rps_mean"], yerr=a["rps_std"], capsize=3)
    ax.set_ylabel("requests / second"); ax.set_title("v6_hybrid: processes x threads topology")
    plt.setp(ax.get_xticklabels(), rotation=30, ha="right"); ax.grid(axis="y", alpha=.3)
    fig.tight_layout(); fig.savefig(os.path.join(R, "scaling_topology.png"), dpi=150); plt.close(fig)
    fig, ax = plt.subplots(figsize=(7, 4.2))
    for p_, g in a.groupby("procs"):
        g = g.sort_values("total_workers"); ax.plot(g["total_workers"], g["rps_mean"], marker="o", label=f"{p_} process(es)")
    ax.set_xscale("log", base=2); ax.set_xlabel("total worker threads (procs x threads)"); ax.set_ylabel("requests / second")
    ax.set_title("Scaling with worker count"); ax.grid(alpha=.3); ax.legend()
    fig.tight_layout(); fig.savefig(os.path.join(R, "scaling_workers.png"), dpi=150); plt.close(fig)
sy = os.path.join(R, "syscalls.csv")
if os.path.exists(sy):
    d = pd.read_csv(sy)
    d["label"] = d["config"].str.split(" ").str[0] + " " + d["config"].str.split(" ").str[1] + "\n" + d["url"]
    fig, ax = plt.subplots(figsize=(8, 4.4))
    ax.bar(d["label"], d["syscalls_per_req"]); ax.set_ylabel("syscalls per request")
    ax.set_title("Syscalls per request (v6 built-in counters)"); ax.grid(axis="y", alpha=.3)
    plt.setp(ax.get_xticklabels(), fontsize=7)
    fig.tight_layout(); fig.savefig(os.path.join(R, "syscalls_per_req.png"), dpi=150); plt.close(fig)
if not (os.path.exists(bench) or os.path.exists(abl) or os.path.exists(sc) or os.path.exists(sy)):
    sys.exit("no results found - run `make bench` / `make ablation` first")
