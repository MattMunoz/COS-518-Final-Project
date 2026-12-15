#!/usr/bin/env python3
import os
import pandas as pd
import matplotlib.pyplot as plt
from mpl_toolkits.axes_grid1.inset_locator import inset_axes
import numpy as np


STYLE_MAP = {
    '2pl_nw':    {'label': '2PL No-Wait',  'color': '#1f77b4', 'marker': 'o', 'linestyle': '-'},
    '2pl_wd':    {'label': '2PL Wait-Die', 'color': '#ff7f0e', 'marker': 's', 'linestyle': '--'},
    'occ':       {'label': 'OCC',          'color': '#2ca02c', 'marker': '^', 'linestyle': '-.'},
    'mvcc':      {'label': 'MVCC',         'color': '#d62728', 'marker': 'D', 'linestyle': ':'},
    'calvin':    {'label': 'CALVIN',       'color': '#9467bd', 'marker': 'v', 'linestyle': '-'},
    'silo':      {'label': 'Silo',         'color': '#8c564b', 'marker': 'p', 'linestyle': '--'},
    'tictoc':    {'label': 'TicToc',       'color': '#e377c2', 'marker': '*', 'linestyle': '-.'},
    'polyjuice': {'label': 'Polyjuice',    'color': '#7f7f7f', 'marker': 'h', 'linestyle': ':'},
}


def plot_lines(ax, df, x_col, xlabel, ylabel, title, xticks=None, xlim=None):
    for alg, cfg in STYLE_MAP.items():
        sub = df[df['algorithm'] == alg].sort_values(x_col)
        if sub.empty:
            continue
        ax.plot(
            sub[x_col],
            sub['throughput_k'],
            label=cfg['label'],
            color=cfg['color'],
            marker=cfg['marker'],
            linestyle=cfg['linestyle'],
            linewidth=1.6,
            markersize=5.5,
        )
    ax.set_title(title, fontweight='bold', fontsize=11, pad=8)
    ax.set_xlabel(xlabel, fontweight='bold')
    ax.set_ylabel(ylabel, fontweight='bold')
    ax.set_ylim(bottom=0)
    if xlim is not None:
        ax.set_xlim(*xlim)
    if xticks is not None:
        ax.set_xticks(xticks)
    ax.grid(True, linestyle='-', linewidth=0.5, color='#e0e0e0')
    ax.tick_params(direction='in', top=True, right=True)


def plot_fig4(ax, df):
    plot_lines(
        ax, df, 'partitions',
        'Partitions Accessed (of 16)', 'System Throughput (Thousand txn/s)',
        'Figure 4: Multi-Partition Txns (Localhost Loopback 2PC)',
        xticks=[1, 2, 4, 6, 8, 12, 16], xlim=(1, 16)
    )
    # Inset zoom for P=2..16 non-Calvin loopback 2PC curves.
    axins = inset_axes(ax, width='56%', height='52%', loc='upper right', borderpad=1.1)
    for alg, cfg in STYLE_MAP.items():
        if alg == 'calvin':
            continue
        sub = df[(df['algorithm'] == alg) & (df['partitions'] >= 2)].sort_values('partitions')
        if sub.empty:
            continue
        axins.plot(
            sub['partitions'],
            sub['throughput_k'],
            color=cfg['color'],
            marker=cfg['marker'],
            linestyle=cfg['linestyle'],
            linewidth=1.2,
            markersize=4.0,
        )
    axins.set_title('Zoom: Non-Calvin 2PC (P=2..16)', fontsize=8.5, fontweight='bold', pad=3)
    axins.set_xlim(2, 16)
    axins.set_ylim(0, 3.2)
    axins.set_xticks([2, 4, 8, 12, 16])
    axins.tick_params(labelsize=7.5, direction='in', top=True, right=True)
    axins.grid(True, linestyle='-', linewidth=0.4, color='#e0e0e0')


def plot_fig8_bars(ax, df):
    order = ['calvin', 'occ', 'mvcc', '2pl_nw', '2pl_wd', 'silo', 'tictoc', 'polyjuice']
    df = df.set_index('algorithm').reindex([a for a in order if a in df['algorithm'].values])
    labels = [STYLE_MAP[a]['label'] for a in df.index]
    x = np.arange(len(labels))

    components = [
        ('processing_us',  'Processing',    '#4daf4a'),
        ('cc_blocking_us', 'CC Blocking',   '#e41a1c'),
        ('cc_manager_us',  'CC Manager',    '#ff7f00'),
        ('work_queue_us',  'Work Queue',    '#984ea3'),
        ('abort_retry_us', 'Abort / Retry', '#a65628'),
        ('twopc_net_us',   '2PC / Network', '#377eb8'),
    ]

    # Plot stacked bars with y capped at 95 us so all 7 non-Calvin protocols are clearly readable;
    # Calvin's batch work-queue bar (9,423 us) is truncated with a break annotation.
    y_cap = 95.0
    bottom = np.zeros(len(labels))
    for col, comp_label, color in components:
        vals = df[col].to_numpy(dtype=float)
        ax.bar(x, vals, bottom=bottom, label=comp_label, color=color, edgecolor='black', linewidth=0.5, width=0.62)
        bottom += vals

    ax.set_title('Figure 8: Latency Breakdown (Local, theta=0.6, 50% Update Txns)', fontweight='bold', fontsize=11, pad=8)
    ax.set_ylabel('Avg. Latency per Commit (us)', fontweight='bold')
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=22, ha='right')
    ax.set_ylim(0, y_cap)
    ax.grid(True, axis='y', linestyle='-', linewidth=0.5, color='#e0e0e0')
    ax.tick_params(direction='in', top=True, right=True)
    ax.legend(loc='upper right', fontsize=8, frameon=True, ncol=2)

    if 'calvin' in df.index:
        calvin_row = df.loc['calvin']
        calvin_total = float(
            calvin_row['processing_us'] + calvin_row['cc_blocking_us'] +
            calvin_row['cc_manager_us'] + calvin_row['work_queue_us'] +
            calvin_row['abort_retry_us'] + calvin_row['twopc_net_us']
        )
        # Draw break lines across the top of CALVIN's bar and annotate true total.
        ax.plot([-0.34, 0.34], [y_cap - 5.5, y_cap - 3.0], color='white', linewidth=3.5, zorder=5)
        ax.plot([-0.34, 0.34], [y_cap - 5.5, y_cap - 3.0], color='black', linewidth=1.0, zorder=6)
        ax.plot([-0.34, 0.34], [y_cap - 8.5, y_cap - 6.0], color='white', linewidth=3.5, zorder=5)
        ax.plot([-0.34, 0.34], [y_cap - 8.5, y_cap - 6.0], color='black', linewidth=1.0, zorder=6)
        ax.annotate(
            f"CALVIN total: {calvin_total:,.0f} us\n(Work Queue: {calvin_row['work_queue_us']:,.0f} us,\nCC Blocking: {calvin_row['cc_blocking_us']:.1f} us)",
            xy=(0.31, y_cap - 5.0),
            xytext=(0.75, y_cap - 18.0),
            fontsize=8,
            bbox=dict(boxstyle='round,pad=0.3', fc='#f7f2fb', ec='#9467bd', lw=0.8),
            arrowprops=dict(arrowstyle='->', color='#9467bd', lw=1.0),
        )


def save_single(plot_fn, out_path, add_legend=True):
    fig, ax = plt.subplots(figsize=(6.8, 4.6), dpi=300)
    plot_fn(ax)
    if add_legend:
        handles, labels = ax.get_legend_handles_labels()
        fig.legend(
            handles, labels,
            loc='lower center',
            bbox_to_anchor=(0.5, -0.02),
            ncol=4,
            frameon=True,
            edgecolor='black',
            fontsize=8.5,
        )
        plt.tight_layout(rect=[0, 0.12, 1, 1])
    else:
        plt.tight_layout()
    plt.savefig(out_path, dpi=300, bbox_inches='tight')
    plt.close(fig)
    print(f"Saved '{out_path}'")


def main():
    results_dir = '/root/deneva/results'
    fig2_df = pd.read_csv(os.path.join(results_dir, 'fig2_contention.csv'))
    fig3_df = pd.read_csv(os.path.join(results_dir, 'fig3_update_rate.csv'))
    fig4_df = pd.read_csv(os.path.join(results_dir, 'fig4_multipartition.csv'))
    fig8_df = pd.read_csv(os.path.join(results_dir, 'fig8_latency_breakdown.csv'))

    for df in (fig2_df, fig3_df, fig4_df):
        df['throughput_k'] = pd.to_numeric(df['throughput']) / 1000.0

    plt.rcParams.update({
        'font.family': 'serif',
        'font.size': 10,
        'axes.labelsize': 10.5,
        'xtick.labelsize': 9,
        'ytick.labelsize': 9,
        'legend.fontsize': 9,
    })

    # Combined 2x2 figure
    fig, axes = plt.subplots(2, 2, figsize=(13.8, 9.8), dpi=300)
    plot_lines(
        axes[0, 0], fig2_df, 'theta',
        'Skew Factor (Theta)', 'System Throughput (Thousand txn/s)',
        'Figure 2: Contention (50% Read / 50% RMW)',
        xticks=[0.0, 0.2, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9], xlim=(0.0, 0.9)
    )
    plot_lines(
        axes[0, 1], fig3_df, 'update_pct',
        '% of Update Transactions', 'System Throughput (Thousand txn/s)',
        'Figure 3: Update Rate (theta=0.6)',
        xticks=[0, 20, 40, 60, 80, 100], xlim=(0, 100)
    )
    plot_fig4(axes[1, 0], fig4_df)
    plot_fig8_bars(axes[1, 1], fig8_df)

    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(
        handles, labels,
        loc='lower center',
        bbox_to_anchor=(0.5, 0.01),
        ncol=4,
        frameon=True,
        edgecolor='black',
    )

    plt.tight_layout(rect=[0, 0.07, 1, 1])
    out_combined = os.path.join(results_dir, 'figures_2_3_4_8.png')
    plt.savefig(out_combined, dpi=300, bbox_inches='tight')
    plt.close(fig)
    print(f"Saved '{out_combined}'")

    # Individual publication-ready figures
    save_single(
        lambda ax: plot_lines(
            ax, fig2_df, 'theta',
            'Skew Factor (Theta)', 'System Throughput (Thousand txn/s)',
            'Figure 2: Contention (50% Read / 50% RMW)',
            xticks=[0.0, 0.2, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9], xlim=(0.0, 0.9)
        ),
        os.path.join(results_dir, 'fig2_contention.png'),
        add_legend=True,
    )
    save_single(
        lambda ax: plot_lines(
            ax, fig3_df, 'update_pct',
            '% of Update Transactions', 'System Throughput (Thousand txn/s)',
            'Figure 3: Update Rate (theta=0.6)',
            xticks=[0, 20, 40, 60, 80, 100], xlim=(0, 100)
        ),
        os.path.join(results_dir, 'fig3_update_rate.png'),
        add_legend=True,
    )
    save_single(
        lambda ax: plot_fig4(ax, fig4_df),
        os.path.join(results_dir, 'fig4_multipartition.png'),
        add_legend=True,
    )
    save_single(
        lambda ax: plot_fig8_bars(ax, fig8_df),
        os.path.join(results_dir, 'fig8_latency_breakdown.png'),
        add_legend=False,
    )


if __name__ == '__main__':
    main()
