#!/usr/bin/env python3
import os
import pandas as pd
import matplotlib.pyplot as plt

def main():
    skew_csv = 'results/benchmark_summary.csv'
    update_csv = 'results/update_rate_summary.csv'
    if not os.path.exists(skew_csv):
        print(f"Error: CSV file '{skew_csv}' not found.")
        return

    df_skew = pd.read_csv(skew_csv)
    df_skew['theta'] = pd.to_numeric(df_skew['theta'])
    df_skew['throughput'] = pd.to_numeric(df_skew['throughput']) / 1000.0
    df_skew['abort_rate'] = pd.to_numeric(df_skew['abort_rate'])

    has_update = os.path.exists(update_csv)
    if has_update:
        df_upd = pd.read_csv(update_csv)
        df_upd['update_pct'] = pd.to_numeric(df_upd['update_pct'])
        df_upd['throughput'] = pd.to_numeric(df_upd['throughput']) / 1000.0

    plt.rcParams.update({
        'font.family': 'serif',
        'font.size': 10,
        'axes.labelsize': 11,
        'xtick.labelsize': 9.5,
        'ytick.labelsize': 9.5,
        'legend.fontsize': 9,
    })

    style_map = {
        '2pl_nw':    {'label': '2PL No-Wait',  'color': '#1f77b4', 'marker': 'o', 'linestyle': '-'},
        '2pl_wd':    {'label': '2PL Wait-Die', 'color': '#ff7f0e', 'marker': 's', 'linestyle': '--'},
        'occ':       {'label': 'OCC',          'color': '#2ca02c', 'marker': '^', 'linestyle': '-.'},
        'mvcc':      {'label': 'MVCC',         'color': '#d62728', 'marker': 'D', 'linestyle': ':'},
        'calvin':    {'label': 'CALVIN',       'color': '#9467bd', 'marker': 'v', 'linestyle': '-'},
        'silo':      {'label': 'Silo',         'color': '#8c564b', 'marker': 'p', 'linestyle': '--'},
        'tictoc':    {'label': 'TicToc',       'color': '#e377c2', 'marker': '*', 'linestyle': '-.'},
        'polyjuice': {'label': 'Polyjuice',    'color': '#7f7f7f', 'marker': 'h', 'linestyle': ':'},
    }

    ncols = 3 if has_update else 2
    fig, axes = plt.subplots(1, ncols, figsize=(5.5 * ncols, 4.4), dpi=300)
    ax1, ax2 = axes[0], axes[1]
    ax3 = axes[2] if has_update else None

    for alg in df_skew['algorithm'].unique():
        if alg not in style_map:
            continue
        alg_df = df_skew[df_skew['algorithm'] == alg].sort_values('theta')
        cfg = style_map[alg]
        common_kw = dict(
            label=cfg['label'],
            color=cfg['color'],
            marker=cfg['marker'],
            linestyle=cfg['linestyle'],
            linewidth=1.5,
            markersize=5.5,
        )
        ax1.plot(alg_df['theta'], alg_df['throughput'], **common_kw)
        ax2.plot(alg_df['theta'], alg_df['abort_rate'], **common_kw)

    ax1.set_xlabel('Skew Factor (Theta)', fontweight='bold')
    ax1.set_ylabel('System Throughput\n(Thousand txn/s)', fontweight='bold')
    ax1.set_xlim(0.0, 0.9)
    ax1.set_ylim(bottom=0)
    ax1.set_xticks([0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9])
    ax1.grid(True, linestyle='-', linewidth=0.5, color='#e0e0e0')
    ax1.tick_params(direction='in', top=True, right=True)

    ax2.set_xlabel('Skew Factor (Theta)', fontweight='bold')
    ax2.set_ylabel('Abort Rate (%)', fontweight='bold')
    ax2.set_xlim(0.0, 0.9)
    ax2.set_ylim(0, 100)
    ax2.set_xticks([0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9])
    ax2.grid(True, linestyle='-', linewidth=0.5, color='#e0e0e0')
    ax2.tick_params(direction='in', top=True, right=True)

    if ax3 is not None:
        for alg in df_upd['algorithm'].unique():
            if alg not in style_map:
                continue
            alg_df = df_upd[df_upd['algorithm'] == alg].sort_values('update_pct')
            cfg = style_map[alg]
            ax3.plot(
                alg_df['update_pct'],
                alg_df['throughput'],
                label=cfg['label'],
                color=cfg['color'],
                marker=cfg['marker'],
                linestyle=cfg['linestyle'],
                linewidth=1.5,
                markersize=5.5,
            )
        ax3.set_xlabel('% of Update Transactions', fontweight='bold')
        ax3.set_ylabel('System Throughput\n(Thousand txn/s)', fontweight='bold')
        ax3.set_xlim(0, 100)
        ax3.set_ylim(bottom=0)
        ax3.set_xticks([0, 20, 40, 60, 80, 100])
        ax3.grid(True, linestyle='-', linewidth=0.5, color='#e0e0e0')
        ax3.tick_params(direction='in', top=True, right=True)

    handles, labels = ax1.get_legend_handles_labels()
    fig.legend(
        handles, labels,
        loc='lower center',
        bbox_to_anchor=(0.5, -0.04),
        ncol=4,
        frameon=True,
        edgecolor='black',
    )

    plt.tight_layout()
    plt.subplots_adjust(bottom=0.24)
    output_path = 'results/paper_benchmark_charts.png'
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"Saved '{output_path}'")

if __name__ == '__main__':
    main()
