# Deneva Local Concurrency Control Evaluation (COS 518)

A local C++20 reproduction and extension of **"An Evaluation of Distributed Concurrency Control"** (Harding, Van Aken, Pavlo, Stonebraker — VLDB 2017, see `Eval of Concurrency Control.pdf`), evaluating the paper's classic concurrency control protocols alongside three modern extensions: **Silo**, **TicToc**, and **Polyjuice**.

---

## Protocols Implemented

> For a detailed conceptual guide to each protocol—how it works, real-world applications, and key trade-offs—see [README_PROTOCOLS.md](README_PROTOCOLS.md).

| CLI Name | Protocol | Type / Summary |
| :--- | :--- | :--- |
| `2pl_nw` | 2PL No-Wait | Pessimistic strict 2PL with shared read / exclusive write locks; aborts immediately on conflict. |
| `2pl_wd` | 2PL Wait-Die | Pessimistic strict 2PL with shared/exclusive locks; older transactions wait, younger abort. |
| `occ` | OCC | Optimistic concurrency control with address-ordered write-set locking and read-set timestamp validation. |
| `mvcc` | MVCC | Multi-version timestamp ordering with per-row version chains (`kMaxVersionsPerRow = 32`). |
| `calvin` | CALVIN | Deterministic scheduling: sequencer pre-declares read/write sets and enqueues row locks in strict `txn_id` order per batch; zero aborts and no 2PC. |
| `silo` | **Silo** *(extension)* | Lock-free optimistic reads using a 64-bit atomic `tid_word` (bit 63 lock bit + epoch/version), background `epoch_loop()`, and address-ordered commit locks. |
| `tictoc` | **TicToc** *(extension)* | Decentralized timestamp-range OCC with seqlock optimistic reads (`wts`, `rts`), local `commit_ts = max(read.wts, write.rts + 1)`, and lock-free `rts` fast-path / `try_lock` extension. |
| `polyjuice` | **Polyjuice** *(extension)* | Unified hybrid row protocol supporting optimistic reads, Wait-Die shared/exclusive locks, per-row contention tracking, and throughput-guided switching across `OPTIMISTIC_OCC`, `HYBRID_ADAPTIVE`, and `PESSIMISTIC_2PL`. |

---

## Build, Test, and Re-Run Experiments

### 1. Build & Unit Tests
```bash
cmake --build /root/deneva/build -j
ctest --test-dir /root/deneva/build --output-on-failure
```
All **22/22** GoogleTest unit tests pass (`StorageTest`, `ConcurrencyTest`, `ThreadPoolTest`, `WorkloadTest`, `TransportTest`, `TwoPhaseCommitTest`, `PartitionTest`, `MPMCQueueTest`).

### 2. Run Paper Figure Sweeps (Figures 2, 3, 4, and 8)
```bash
/root/deneva/scripts/run_paper_figures.sh
```
This produces the CSV datasets in `results/`:
* `results/fig2_contention.csv`
* `results/fig3_update_rate.csv`
* `results/fig4_multipartition.csv`
* `results/fig8_latency_breakdown.csv`

*(Original `results/benchmark_summary.csv`, `results/update_rate_summary.csv`, and `results/paper_benchmark_charts.png` are preserved for before/after comparison.)*

### 3. Generate Plots
```bash
MPLCONFIGDIR=/tmp /root/.local/bin/uv run --offline --python 3.11 --with matplotlib --with pandas \
  python /root/deneva/scripts/plot_paper_figures.py
```
Generated figures (300 DPI):
* Combined 2×2 overview: `results/figures_2_3_4_8.png`
* Individual charts:
  * `results/fig2_contention.png`
  * `results/fig3_update_rate.png`
  * `results/fig4_multipartition.png`
  * `results/fig8_latency_breakdown.png`

---

## Experimental Analysis: Local Results vs. VLDB '17 Paper

### Figure 2 — Contention (`Throughput` vs. Zipf Skew $\theta$, 50% Read / 50% RMW)
* **Setup:** 8 worker threads, 1,000 records, 10 ops/txn (5 reads + 5 Read-Modify-Write updates), 15,000 txns/run, `spin_iters = 8000`, $\theta \in [0.0, 0.9]$.
* **Local findings:**
  * At low skew ($\theta = 0.0$), optimistic protocols (`OCC` 585k, `TicToc` 535k, `Silo` 493k) and `2PL No-Wait` (407k) achieve the highest throughput, followed by `Polyjuice` (364k), `MVCC` (260k), `2PL Wait-Die` (255k), and `Calvin` (32.2k, 0% aborts).
  * Past $\theta \approx 0.5$, contention rises sharply across all protocols. At extreme skew ($\theta = 0.9$), **`Silo` (189k, 60.7% aborts)** and **`TicToc` (180k, 63.8% aborts)** outperform every baseline (`2PL No-Wait` 77.9k, `OCC` 74.9k, `Polyjuice` 73.2k, `MVCC` 50.2k, `Calvin` 9.8k, `2PL Wait-Die` 9.6k at 95.2% aborts). Lock-free reads and short spinlocked commit windows give Silo and TicToc a substantial advantage over mutex-latched protocols.
* **Comparison to the paper (Section 4.2):**
  * Matches the paper's throughput plateau up to $\theta \approx 0.5$ and sharp degradation afterward.
  * **Key local difference (`Calvin`):** On the paper's 16-server AWS EC2 cluster, Calvin overtakes every other protocol at $\theta \ge 0.8$ because non-deterministic protocols hold locks across multi-millisecond 2PC network round-trips. Locally (zero network RTT), optimistic commits finish in microseconds, while Calvin pays single-threaded batch sequencer and `condition_variable` lock-queue overhead.

---

### Figure 3 — Update Rate (`Throughput` vs. `% of Update Transactions`, $\theta = 0.6$)
* **Setup:** 8 worker threads, 1,000 records, $\theta = 0.6$, varying `--update_txn_pct` from `0%` to `100%` (read-only transactions execute 10 reads; update transactions execute 5 reads + 5 RMW updates).
* **Local findings:**
  * At `0%` updates (pure read-only), every protocol achieves **`0.00%` aborts**: `MVCC` (743k), `OCC` (682k), `Silo` (643k), `2PL Wait-Die` (617k), `2PL No-Wait` (511k), `TicToc` (471k), `Polyjuice` (466k), `Calvin` (36.8k).
  * At just `10%` updates, **`2PL Wait-Die`** drops sharply from 617k to 281k (38.3% aborts) and continues falling to 54.2k (79.4% aborts) at `100%` updates.
  * At `100%` updates, `Silo` (402k), `OCC` (346k), `TicToc` (304k), `2PL No-Wait` (290k), and `Polyjuice` (259k) remain much higher than `MVCC` (183k) and `2PL Wait-Die` (54.2k).
  * **`Calvin`** remains virtually flat across the entire `0%–100%` range (23k–38k txns/s, `0.00%` aborts).
* **Comparison to the paper (Section 4.3):**
  * Closely reproduces both signature paper findings: (1) `WAIT_DIE`'s steep initial drop once updates are introduced as younger transactions abort before becoming old enough to wait, and (2) `CALVIN`'s update-rate-invariant throughput bounded by the single-threaded deterministic scheduler.

---

### Figure 4 — Multi-Partition Transactions (`Throughput` vs. `Partitions Accessed`, Loopback 2PC)
* **Setup:** 16 logical partitions (`1,600` records total), 16 ops/txn (8 reads + 8 RMW writes), $\theta = 0.6$, varying `--partitions_accessed` $P \in \{1, 2, 4, 6, 8, 12, 16\}$. For $P = 1$, transactions skip 2PC; for $P \ge 2$, non-Calvin protocols run real localhost TCP 2PC rounds via `SocketManager` + `TwoPhaseCommitCoordinator` while holding locks/validation state, whereas `Calvin` skips 2PC.
* **Local findings:**
  * At $P = 1$, non-Calvin protocols achieve **230k–359k txns/s** (`2PL No-Wait` 359k, `OCC` 345k, `TicToc` 323k, `Silo` 315k, `Polyjuice` 308k, `MVCC` 242k, `2PL Wait-Die` 230k) while `Calvin` runs at 33.7k.
  * Once $P \ge 2$, non-Calvin throughput plummets to **0.4k–2.8k txns/s** (shown in the zoomed inset of `fig4_multipartition.png`):
    * Optimistic/MVCC protocols hold locks only during validation/2PC (`OCC` 2.69k $\to$ 0.81k, `MVCC` 1.62k $\to$ 0.86k, `Silo` 1.38k $\to$ 0.70k, `TicToc` 1.21k $\to$ 0.85k; 2–12% aborts).
    * Pessimistic locking protocols (`2PL No-Wait`, `2PL Wait-Die`, `Polyjuice`) hold locks throughout execution *and* 2PC, driving abort rates to ~99% and throughput to 0.41k–0.94k.
  * **`Calvin`** stays at **23.4k–45.6k txns/s (`0.00%` aborts)** because deterministic ordering avoids 2PC entirely.
* **Comparison to the paper (Section 4.4):**
  * Directly reproduces the Figure 4 crossover where Calvin outperforms all 2PC-based protocols as soon as transactions span multiple partitions.
  * **Local nuance:** The $P = 1 \to P = 2$ drop is steeper locally than on EC2 because $P = 1$ runs pure in-memory (~15 µs/txn), whereas `SocketManager` TCP loopback framing + single-coordinator demux adds ~1.9–3.8 ms per multi-partition commit.

---

### Figure 8 — Latency Breakdown (Local Single-Node, $\theta = 0.6$, 50% Update Transactions)
* **Setup:** 8 worker threads, 1,000 records, $\theta = 0.6$, 50% update transactions, 20,000 committed transactions per protocol. Measured per-commit averages in microseconds (µs):

| Protocol | Processing (µs) | CC Blocking (µs) | CC Manager (µs) | Work Queue (µs) | Abort / Retry (µs) | 2PC / Net (µs) | Total (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **TicToc** | 5.0 | 0.0 | 4.3 | 0.9 | 3.8 | 0.0 | **14.0** |
| **Silo** | 5.4 | 0.0 | 3.9 | 0.9 | 4.1 | 0.0 | **14.3** |
| **Polyjuice** | 5.0 | 0.4 | 7.1 | 0.8 | 10.4 | 0.0 | **23.8** |
| **OCC** | 7.3 | 0.0 | 8.0 | 1.5 | 9.7 | 0.0 | **26.5** |
| **MVCC** | 7.3 | 0.0 | 15.0 | 1.5 | 20.4 | 0.0 | **44.3** |
| **2PL No-Wait** | 9.5 | 0.0 | 14.2 | 2.1 | 19.1 | 0.0 | **44.9** |
| **2PL Wait-Die** | 6.0 | 9.2 | 17.6 | 1.4 | 42.1 | 0.0 | **76.2** |
| **CALVIN** | 7.2 | 61.7 | 17.0 | 9,423.4 | 0.0 | 0.0 | **9,509.3** |

* **Comparison to the paper (Section 4.5 / Figure 8):**
  * In the paper's 16-node cluster, `Network`, `CC Blocking`, and `Work Queue` push average latencies into the **1.0–2.5 ms** range.
  * Locally, `2PC / Network` is `0.0 µs`, exposing the raw CPU/CC cost differences: **Silo** and **TicToc** achieve ~14 µs commits via lock-free reads; **2PL Wait-Die** spends most of its 76 µs in `Abort/Retry` and `CC Blocking`; and **Calvin** incurs ~9.4 ms of `Work Queue` latency waiting in the 512-txn deterministic sequencer batch (displayed with a broken-axis annotation in `fig8_latency_breakdown.png`).

---

## Summary of Code Changes

All `[REVIEW: ...]` and `[TODO-COMMENT]` markers across the codebase have been resolved and replaced with explanatory comments documenting each protocol's mechanics and benchmark logic. See [README_PROTOCOLS.md](README_PROTOCOLS.md) for a high-level walkthrough of all eight concurrency control protocols.

### Modified / Added Files
* **Storage & Workload:**
  * `include/deneva/storage/txn_context.hpp` — Added `rts`, `locked`, `commit_ts_`, and `blocking_ns_` tracking.
  * `include/deneva/workload/ycsb_generator.hpp`, `src/workload/ycsb_generator.cpp` — Added optional per-thread `seed` parameter.
* **Extensions:**
  * `include/deneva/concurrency/silo.hpp`, `src/concurrency/silo.cpp` — Atomic 64-bit `tid_word` lock bit, lock-free `access_read()`, background `epoch_loop()`, writeback moved to `commit()`.
  * `include/deneva/concurrency/tictoc.hpp`, `src/concurrency/tictoc.cpp` — Replaced centralized `global_ts_` with seqlock optimistic reads, decentralized `commit_ts`, read-set `wts` validation, and `rts` extension.
  * `include/deneva/concurrency/polyjuice.hpp`, `src/concurrency/polyjuice.cpp` — Replaced pure-OCC stub with unified `RowHeaderPolyjuice`, hybrid optimistic/Wait-Die execution, per-row contention tracking, and throughput-guided `record_outcome()` adaptation.
* **Paper Baselines:**
  * `include/deneva/concurrency/two_phase_locking.hpp`, `src/concurrency/two_phase_locking.cpp` — Shared reader locks + Wait-Die/No-Wait upgrade handling + blocking-time instrumentation.
  * `include/deneva/concurrency/mvcc.hpp`, `src/concurrency/mvcc.cpp` — Per-row version chain (`RowVersion`) with snapshot lookup and bounded pruning.
  * `include/deneva/concurrency/calvin.hpp`, `src/concurrency/calvin.cpp` — Condition-variable `wait_row()`, deterministic batch lock enqueuing (`enqueue_txn_locks()` / `acquire_enqueued_locks()`), and multi-reader promotion in `unlock_row()`.
* **Documentation:**
  * `README_PROTOCOLS.md` — Conceptual guide explaining all 8 concurrency control protocols, how they function, their real-world applications, and trade-offs.
* **Benchmark, Tests, & Scripts:**
  * `benchmarks/main_benchmark.cpp` — Thread-local `YCSBGenerator`, fair `spin_iters` across all protocols, deterministic Calvin batch path, RMW updates, `--update_txn_pct` (Fig. 3), `--partitions_accessed` loopback TCP 2PC (Fig. 4), and latency breakdown metrics (Fig. 8).
  * `tests/test_concurrency.cpp` — Added 5 tests (`TwoPhaseLockingSharedReads`, `MVCCVersionChainAndWriteConflict`, `SiloConflictDetection`, `TicTocConflictDetection`, `PolyjuiceExecutionAndConflict`).
  * `scripts/run_paper_figures.sh`, `scripts/plot_paper_figures.py` — End-to-end sweep and plotting pipeline for Figures 2, 3, 4, and 8.
