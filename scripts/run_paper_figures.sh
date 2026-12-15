#!/usr/bin/env bash
set -euo pipefail

BIN="/root/deneva/build/benchmarks/main_benchmark"
RESULTS_DIR="/root/deneva/results"
mkdir -p "${RESULTS_DIR}"

ALGS=("2pl_nw" "2pl_wd" "occ" "mvcc" "calvin" "silo" "tictoc" "polyjuice")
THETAS=("0.0" "0.2" "0.4" "0.5" "0.55" "0.6" "0.65" "0.7" "0.75" "0.8" "0.85" "0.9")
UPDATE_PCTS=("0" "10" "20" "30" "40" "50" "60" "70" "80" "90" "100")
PARTITIONS=("1" "2" "4" "6" "8" "12" "16")

FIG2_CSV="${RESULTS_DIR}/fig2_contention.csv"
FIG3_CSV="${RESULTS_DIR}/fig3_update_rate.csv"
FIG4_CSV="${RESULTS_DIR}/fig4_multipartition.csv"
FIG8_CSV="${RESULTS_DIR}/fig8_latency_breakdown.csv"

echo "algorithm,theta,throughput,abort_rate" > "${FIG2_CSV}"
echo "algorithm,update_pct,throughput,abort_rate" > "${FIG3_CSV}"
echo "algorithm,partitions,throughput,abort_rate" > "${FIG4_CSV}"
echo "algorithm,processing_us,cc_blocking_us,cc_manager_us,work_queue_us,abort_retry_us,twopc_net_us,throughput,abort_rate" > "${FIG8_CSV}"

extract_field() {
    local output="$1"
    local label="$2"
    echo "${output}" | grep "${label}" | awk -F':' '{print $2}' | awk '{print $1}'
}

echo "=== Running Figure 2: Contention (Throughput vs Theta) ==="
for alg in "${ALGS[@]}"; do
    for theta in "${THETAS[@]}"; do
        OUT=$("${BIN}" --cc_alg "${alg}" --zipf_theta "${theta}" --write_ops 5 --threads 8 --num_records 1000 --txn_count 15000 --spin_iters 8000)
        TPUT=$(extract_field "${OUT}" "Throughput")
        ABRT=$(extract_field "${OUT}" "Abort Rate")
        echo "${alg},${theta},${TPUT},${ABRT}" >> "${FIG2_CSV}"
    done
    echo "  Completed Fig 2 for ${alg}"
done

echo "=== Running Figure 3: Update Rate (Throughput vs % Update Txns, theta=0.6) ==="
for alg in "${ALGS[@]}"; do
    for pct in "${UPDATE_PCTS[@]}"; do
        OUT=$("${BIN}" --cc_alg "${alg}" --zipf_theta 0.6 --update_txn_pct "${pct}" --threads 8 --num_records 1000 --txn_count 15000 --spin_iters 8000)
        TPUT=$(extract_field "${OUT}" "Throughput")
        ABRT=$(extract_field "${OUT}" "Abort Rate")
        echo "${alg},${pct},${TPUT},${ABRT}" >> "${FIG3_CSV}"
    done
    echo "  Completed Fig 3 for ${alg}"
done

echo "=== Running Figure 4: Multi-Partition Transactions (Loopback 2PC, 16 ops, theta=0.6) ==="
for alg in "${ALGS[@]}"; do
    for parts in "${PARTITIONS[@]}"; do
        TXNS=1000
        if [ "${parts}" -eq 1 ]; then
            TXNS=10000
        fi
        OUT=$("${BIN}" --cc_alg "${alg}" --zipf_theta 0.6 --partitions_accessed "${parts}" --threads 8 --num_records 1600 --txn_count "${TXNS}" --spin_iters 8000)
        TPUT=$(extract_field "${OUT}" "Throughput")
        ABRT=$(extract_field "${OUT}" "Abort Rate")
        echo "${alg},${parts},${TPUT},${ABRT}" >> "${FIG4_CSV}"
    done
    echo "  Completed Fig 4 for ${alg}"
done

echo "=== Running Figure 8: Latency Breakdown (Local, theta=0.6, 50% Update Txns) ==="
for alg in "${ALGS[@]}"; do
    OUT=$("${BIN}" --cc_alg "${alg}" --zipf_theta 0.6 --update_txn_pct 50 --threads 8 --num_records 1000 --txn_count 20000 --spin_iters 8000)
    PROC=$(extract_field "${OUT}" "Avg Processing")
    BLK=$(extract_field "${OUT}" "Avg CC Blocking")
    MGR=$(extract_field "${OUT}" "Avg CC Manager")
    WQ=$(extract_field "${OUT}" "Avg Work Queue")
    ABT=$(extract_field "${OUT}" "Avg Abort/Retry")
    NET=$(extract_field "${OUT}" "Avg 2PC/Network")
    TPUT=$(extract_field "${OUT}" "Throughput")
    ABRT=$(extract_field "${OUT}" "Abort Rate")
    echo "${alg},${PROC},${BLK},${MGR},${WQ},${ABT},${NET},${TPUT},${ABRT}" >> "${FIG8_CSV}"
    echo "  Completed Fig 8 for ${alg}"
done

echo "All sweeps complete!"
