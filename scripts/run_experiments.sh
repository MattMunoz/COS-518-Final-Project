#!/usr/bin/env bash
set -e

RESULTS_DIR="results"
mkdir -p ${RESULTS_DIR}
SKEW_CSV="${RESULTS_DIR}/benchmark_summary.csv"
UPDATE_CSV="${RESULTS_DIR}/update_rate_summary.csv"

echo "algorithm,theta,throughput,abort_rate" > ${SKEW_CSV}
echo "algorithm,update_pct,throughput,abort_rate" > ${UPDATE_CSV}

ALGS=("2pl_nw" "2pl_wd" "occ" "mvcc" "calvin" "silo" "tictoc" "polyjuice")
THETAS=("0.0" "0.2" "0.4" "0.5" "0.55" "0.6" "0.65" "0.7" "0.75" "0.8" "0.85" "0.9")
WRITE_OPS=("0" "1" "2" "3" "4" "5" "6" "7" "8" "9" "10")

echo "================================================="
echo "   STARTING DENEVA BENCHMARK EXPERIMENT SWEEP   "
echo "================================================="

for alg in "${ALGS[@]}"; do
    for theta in "${THETAS[@]}"; do
        echo -n "Running ${alg} (theta=${theta})... "
        OUTPUT=$(./build/benchmarks/main_benchmark --cc_alg ${alg} --zipf_theta ${theta} --write_ops 5 --threads 8 --num_records 1000 --txn_count 50000 --spin_iters 8000 2>&1)

        THROUGHPUT=$(echo "${OUTPUT}" | grep "Throughput" | awk '{print $3}')
        ABORT_RATE=$(echo "${OUTPUT}" | grep "Abort Rate" | awk '{print $4}')

        echo "${alg},${theta},${THROUGHPUT},${ABORT_RATE}" >> ${SKEW_CSV}
        echo "Done (${THROUGHPUT} txns/sec, Abort Rate: ${ABORT_RATE}%)"
    done
done

echo "================================================="
echo "   RUNNING % UPDATE TRANSACTIONS SWEEP (THETA=0.6)"
echo "================================================="

for alg in "${ALGS[@]}"; do
    for wops in "${WRITE_OPS[@]}"; do
        pct=$((wops * 10))
        echo -n "Running ${alg} (update_pct=${pct}%)... "
        OUTPUT=$(./build/benchmarks/main_benchmark --cc_alg ${alg} --zipf_theta 0.6 --write_ops ${wops} --threads 8 --num_records 1000 --txn_count 50000 --spin_iters 8000 2>&1)

        THROUGHPUT=$(echo "${OUTPUT}" | grep "Throughput" | awk '{print $3}')
        ABORT_RATE=$(echo "${OUTPUT}" | grep "Abort Rate" | awk '{print $4}')

        echo "${alg},${pct},${THROUGHPUT},${ABORT_RATE}" >> ${UPDATE_CSV}
        echo "Done (${THROUGHPUT} txns/sec, Abort Rate: ${ABORT_RATE}%)"
    done
done

echo "Sweep complete! Results written to ${SKEW_CSV} and ${UPDATE_CSV}"
