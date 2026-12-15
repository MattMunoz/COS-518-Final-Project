#include <iostream>
#include <string>
#include <memory>
#include <chrono>
#include <vector>
#include <thread>
#include <atomic>
#include <future>
#include <iomanip>
#include <algorithm>
#include <utility>
#include <unordered_map>
#include <mutex>
#include <condition_variable>
#include <random>

#include "deneva/concurrency/two_phase_locking.hpp"
#include "deneva/concurrency/occ.hpp"
#include "deneva/concurrency/mvcc.hpp"
#include "deneva/concurrency/calvin.hpp"
#include "deneva/concurrency/silo.hpp"
#include "deneva/concurrency/tictoc.hpp"
#include "deneva/concurrency/polyjuice.hpp"
#include "deneva/common/thread_pool.hpp"
#include "deneva/workload/ycsb_generator.hpp"
#include "deneva/transport/partition_manager.hpp"
#include "deneva/transport/socket_manager.hpp"
#include "deneva/transport/two_phase_commit.hpp"

using namespace deneva;

// set for benchmark parameters and defaults
struct BenchmarkConfig {
    uint32_t node_id{0};
    uint32_t num_nodes{1};
    std::string cc_alg{"occ"};
    uint32_t threads{4};
    double zipf_theta{0.0};
    uint64_t txn_count{50000};
    uint64_t num_records{10000};
    uint32_t spin_iters{100};
    uint32_t write_ops{5};
    int32_t update_txn_pct{-1};       // If >= 0, % of txns that are 5R/5W updates vs 10R read-only (Fig. 3)
    uint32_t partitions_accessed{0};  // If >= 1, Fig. 4 multi-partition mode (16 ops across P of 16 partitions)
};

// argument parsing for benchmark config
BenchmarkConfig parse_args(int argc, char* argv[]) {
    BenchmarkConfig config;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--node_id" && i + 1 < argc) config.node_id = std::stoul(argv[++i]);
        else if (arg == "--num_nodes" && i + 1 < argc) config.num_nodes = std::stoul(argv[++i]);
        else if (arg == "--cc_alg" && i + 1 < argc) config.cc_alg = argv[++i];
        else if (arg == "--threads" && i + 1 < argc) config.threads = std::stoul(argv[++i]);
        else if (arg == "--zipf_theta" && i + 1 < argc) config.zipf_theta = std::stod(argv[++i]);
        else if (arg == "--txn_count" && i + 1 < argc) config.txn_count = std::stoull(argv[++i]);
        else if (arg == "--num_records" && i + 1 < argc) config.num_records = std::stoull(argv[++i]);
        else if (arg == "--spin_iters" && i + 1 < argc) config.spin_iters = std::stoul(argv[++i]);
        else if (arg == "--write_ops" && i + 1 < argc) config.write_ops = std::min<uint32_t>(10, std::stoul(argv[++i]));
        else if (arg == "--update_txn_pct" && i + 1 < argc) config.update_txn_pct = std::clamp<int32_t>(std::stoi(argv[++i]), 0, 100);
        else if (arg == "--partitions_accessed" && i + 1 < argc) config.partitions_accessed = std::min<uint32_t>(16, std::stoul(argv[++i]));
    }
    return config;
}

// select a cc algo/manager based on the provided string
std::unique_ptr<concurrency::TxnManager> create_cc_manager(const std::string& alg) {
    if (alg == "2pl_nw") return std::make_unique<concurrency::TwoPhaseLockingManager>(concurrency::LockPolicy::NO_WAIT);
    if (alg == "2pl_wd") return std::make_unique<concurrency::TwoPhaseLockingManager>(concurrency::LockPolicy::WAIT_DIE);
    if (alg == "occ") return std::make_unique<concurrency::OCCManager>();
    if (alg == "mvcc") return std::make_unique<concurrency::MVCCManager>();
    if (alg == "calvin") return std::make_unique<concurrency::CalvinManager>();
    if (alg == "silo") return std::make_unique<concurrency::SiloManager>();
    if (alg == "tictoc") return std::make_unique<concurrency::TicTocManager>();
    if (alg == "polyjuice") return std::make_unique<concurrency::PolyjuiceManager>();

    std::cerr << "Unknown CC algorithm: " << alg << ". Defaulting to OCC.\n";
    return std::make_unique<concurrency::OCCManager>();
}

// simulates CPU work by performing a busy-wait loop for a specified number of iterations.
inline void simulate_work(uint32_t iterations) {
    volatile uint64_t dummy = 0;
    for (uint32_t i = 0; i < iterations; ++i) {
        dummy = dummy + i;
    }
}

// main benchmark entry point
int main(int argc, char* argv[]) {
    BenchmarkConfig config = parse_args(argc, argv);

    const uint32_t num_writes = config.write_ops;
    const uint32_t num_reads = 10 - num_writes;

    std::cout << "=================================================\n";
    std::cout << "        DENEVA DISTRIBUTED BENCHMARK HARNESS     \n";
    std::cout << "=================================================\n";
    std::cout << " Node ID          : " << config.node_id << "\n";
    std::cout << " Total Nodes      : " << config.num_nodes << "\n";
    std::cout << " CC Algorithm     : " << config.cc_alg << "\n";
    std::cout << " Worker Threads   : " << config.threads << "\n";
    std::cout << " Zipf Skew (theta): " << config.zipf_theta << "\n";
    std::cout << " Target Txns      : " << config.txn_count << "\n";
    std::cout << " Total Records    : " << config.num_records << "\n";
    std::cout << " Spin Iterations  : " << config.spin_iters << "\n";
    std::cout << " Update Ops (/10) : " << num_writes << "\n";
    std::cout << "-------------------------------------------------\n";

    // create the concurrency control manager and partition manager
    auto cc_manager = create_cc_manager(config.cc_alg);
    transport::PartitionManager partition_mgr(config.num_nodes, config.node_id, config.num_records);

    // create a table and populate it with records that belong to this node based on partitioning
    storage::Table table("ycsb_table", 64);
    for (uint64_t i = 0; i < config.num_records; ++i) {
        if (partition_mgr.get_node_id(i) == config.node_id) {
            auto* row_ptr = table.insert_row(i);
            cc_manager->init_row(row_ptr);
        }
    }

    // Create the thread pool and per-thread YCSB workload generators.
    common::ThreadPool pool(config.threads);

    // Atomic counters for committed, aborted, and attempted transactions.
    std::atomic<uint64_t> committed_txns{0};
    std::atomic<uint64_t> aborted_txns{0};
    std::atomic<uint64_t> attempted_txns{0};
    std::atomic<uint64_t> global_ts{1};

    // Latency breakdown accumulators (nanoseconds summed across committed transactions for Fig. 8).
    std::atomic<uint64_t> total_processing_ns{0};
    std::atomic<uint64_t> total_cc_manager_ns{0};
    std::atomic<uint64_t> total_cc_blocking_ns{0};
    std::atomic<uint64_t> total_work_queue_ns{0};
    std::atomic<uint64_t> total_abort_ns{0};
    std::atomic<uint64_t> total_twopc_ns{0};

    const bool is_calvin = (config.cc_alg == "calvin");
    const bool multi_part_mode = (config.partitions_accessed >= 1);
    constexpr uint32_t kTotalPartitions = 16;

    // Multi-partition helpers (Fig. 4): randomly choose P distinct partitions out of 16 per txn,
    // then round-robin operations across those P partitions while preserving intra-partition skew.
    auto make_partition_picker = [&](std::mt19937_64& prng) {
        std::vector<uint32_t> parts;
        if (!multi_part_mode) return parts;
        std::vector<uint32_t> all_parts(kTotalPartitions);
        for (uint32_t p = 0; p < kTotalPartitions; ++p) all_parts[p] = p;
        std::shuffle(all_parts.begin(), all_parts.end(), prng);
        all_parts.resize(config.partitions_accessed);
        return all_parts;
    };

    auto map_key_to_partition = [&](uint64_t raw_key, const std::vector<uint32_t>& chosen_parts, uint32_t op_idx) -> uint64_t {
        if (chosen_parts.empty()) return raw_key;
        uint32_t part = chosen_parts[op_idx % chosen_parts.size()];
        uint64_t part_size = std::max<uint64_t>(1, config.num_records / kTotalPartitions);
        uint64_t offset = raw_key % part_size;
        return std::min<uint64_t>(part * part_size + offset, config.num_records - 1);
    };

    // Optional loopback TCP 2PC cluster for Fig. 4 (active when partitions_accessed > 1 and !is_calvin):
    // Sets up 1 coordinator socket (node 0) connected to 16 partition sockets (nodes 1..16).
    // Each partition runs a responder thread that ACKs TWO_PHASE_PREPARE packets, and a central
    // demux thread routes incoming PREPARE_ACKs back to the waiting Pending2PC entry by txn_id.
    struct Pending2PC {
        transport::TwoPhaseCommitCoordinator* coord{nullptr};
        uint32_t expected_acks{0};
        uint32_t acks{0};
    };
    std::unique_ptr<transport::SocketManager> coord_socket;
    std::vector<std::unique_ptr<transport::SocketManager>> part_sockets;
    std::atomic<bool> net_running{false};
    std::vector<std::thread> part_threads;
    std::thread demux_thread;
    std::mutex pending_mutex;
    std::condition_variable pending_cv;
    std::unordered_map<uint64_t, Pending2PC> pending_2pc;

    if (multi_part_mode && config.partitions_accessed > 1 && !is_calvin) {
        coord_socket = std::make_unique<transport::SocketManager>(0, 0);
        coord_socket->start_listener();
        part_sockets.resize(kTotalPartitions);
        for (uint32_t p = 0; p < kTotalPartitions; ++p) {
            part_sockets[p] = std::make_unique<transport::SocketManager>(p + 1, 0);
            part_sockets[p]->start_listener();
            coord_socket->connect_to_node(p + 1, "127.0.0.1", part_sockets[p]->port());
            part_sockets[p]->connect_to_node(0, "127.0.0.1", coord_socket->port());
        }
        net_running.store(true);
        for (uint32_t p = 0; p < kTotalPartitions; ++p) {
            part_threads.emplace_back([&, p]() {
                transport::Packet pkt;
                while (net_running.load(std::memory_order_relaxed)) {
                    if (part_sockets[p]->poll_packet(pkt)) {
                        if (pkt.header.type == transport::MessageType::TWO_PHASE_PREPARE) {
                            transport::Packet ack;
                            ack.header.magic_num = 0x444E5641;
                            ack.header.type = transport::MessageType::TWO_PHASE_PREPARE_ACK;
                            ack.header.src_node_id = p + 1;
                            ack.header.dest_node_id = 0;
                            ack.header.txn_id = pkt.header.txn_id;
                            ack.header.payload_size = 0;
                            part_sockets[p]->send_packet(0, ack);
                        }
                    } else {
                        std::this_thread::yield();
                    }
                }
            });
        }
        demux_thread = std::thread([&]() {
            transport::Packet pkt;
            while (net_running.load(std::memory_order_relaxed)) {
                if (coord_socket->poll_packet(pkt)) {
                    if (pkt.header.type == transport::MessageType::TWO_PHASE_PREPARE_ACK) {
                        std::lock_guard<std::mutex> lk(pending_mutex);
                        auto it = pending_2pc.find(pkt.header.txn_id);
                        if (it != pending_2pc.end()) {
                            it->second.coord->receive_prepare_ack(pkt.header.src_node_id, true);
                            it->second.acks++;
                            if (it->second.acks >= it->second.expected_acks) {
                                pending_cv.notify_all();
                            }
                        }
                    }
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }

    auto start_time = std::chrono::high_resolution_clock::now();

    if (is_calvin) {
        // Calvin two-phase deterministic batch execution:
        // Instead of executing optimistically or acquiring locks dynamically on worker threads,
        // Calvin processes transactions in batches of up to kCalvinBatchSize (512):
        //   Phase 1 (Sequencer): A single thread assigns global txn_id order, pre-declares every
        //   transaction's read/write sets, and enqueues all row locks in that strict order.
        //   Phase 2 (Workers):   Pool threads wait until their pre-enqueued locks reach the front
        //   of each row's FIFO queue, run the operations + work spin, and commit with 0% aborts
        //   and no 2PC round-trips.
        auto* calvin_mgr = static_cast<concurrency::CalvinManager*>(cc_manager.get());
        workload::YCSBGenerator seq_ycsb(config.num_records, config.zipf_theta, 0.5, 1337);
        std::mt19937_64 seq_prng(4242);
        std::uniform_int_distribution<int32_t> pct_dist(0, 99);
        constexpr uint64_t kCalvinBatchSize = 512;

        struct CalvinTxnPlan {
            std::unique_ptr<storage::TxnContext> txn;
            std::vector<std::pair<storage::Row*, bool>> ops;
            std::vector<std::pair<storage::Row*, bool>> lock_ops;
            uint64_t seq_idx{0};
            std::chrono::steady_clock::time_point enqueued_at;
        };

        uint64_t scheduled = 0;
        while (scheduled < config.txn_count) {
            uint64_t batch_len = std::min(kCalvinBatchSize, config.txn_count - scheduled);
            std::vector<CalvinTxnPlan> batch;
            batch.reserve(batch_len);

            // Sequencer phase (single-threaded): build each transaction's deterministic key/op plan,
            // record enqueued_at for Fig. 8 Work Queue latency, and immediately call enqueue_txn_locks
            // in strict txn_id order so every row's FIFO lock queue reflects the exact serial schedule
            // before any worker thread begins executing the batch.
            for (uint64_t b = 0; b < batch_len; ++b) {
                uint64_t ts = global_ts.fetch_add(1, std::memory_order_relaxed);
                CalvinTxnPlan plan;
                plan.txn = std::make_unique<storage::TxnContext>(ts, ts);
                plan.seq_idx = scheduled + b;
                plan.enqueued_at = std::chrono::steady_clock::now();

                uint32_t txn_reads = num_reads;
                uint32_t txn_writes = num_writes;
                if (multi_part_mode) {
                    txn_reads = 8;
                    txn_writes = 8;
                } else if (config.update_txn_pct >= 0) {
                    bool is_update = pct_dist(seq_prng) < config.update_txn_pct;
                    txn_reads = is_update ? 5 : 10;
                    txn_writes = is_update ? 5 : 0;
                }

                auto chosen_parts = make_partition_picker(seq_prng);
                plan.ops.reserve(txn_reads + txn_writes);
                plan.lock_ops.reserve(txn_reads + txn_writes);

                uint32_t op_idx = 0;
                for (uint32_t op = 0; op < txn_reads; ++op, ++op_idx) {
                    uint64_t key = map_key_to_partition(seq_ycsb.next_key(), chosen_parts, op_idx);
                    auto* row = table.get_row(key);
                    if (row) {
                        plan.ops.emplace_back(row, false);
                        plan.lock_ops.emplace_back(row, false);
                    }
                }
                for (uint32_t op = 0; op < txn_writes; ++op, ++op_idx) {
                    uint64_t key = map_key_to_partition(seq_ycsb.next_key(), chosen_parts, op_idx);
                    auto* row = table.get_row(key);
                    if (row) {
                        plan.ops.emplace_back(row, true);
                        plan.lock_ops.emplace_back(row, true);
                    }
                }

                calvin_mgr->enqueue_txn_locks(plan.txn.get(), plan.lock_ops);
                batch.push_back(std::move(plan));
            }

            // Worker execution phase (parallel): dispatch each pre-planned transaction to the pool.
            // Workers measure queue wait time, block in acquire_enqueued_locks until all pre-queued
            // locks are granted (tracked as CC Blocking latency), execute reads and RMW writes, run
            // the same spin_iters work loop as every other protocol for fairness, and commit (freeing
            // locks to wake subsequent queued transactions). Wait for the whole batch before the next.
            std::vector<std::future<void>> batch_futures;
            batch_futures.reserve(batch_len);
            for (uint64_t b = 0; b < batch_len; ++b) {
                CalvinTxnPlan* plan_ptr = &batch[b];
                batch_futures.push_back(pool.enqueue([&, plan_ptr]() {
                    auto t_start = std::chrono::steady_clock::now();
                    uint64_t q_ns = static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(t_start - plan_ptr->enqueued_at).count());

                    attempted_txns.fetch_add(1, std::memory_order_relaxed);
                    calvin_mgr->acquire_enqueued_locks(plan_ptr->txn.get(), plan_ptr->lock_ops);

                    auto t_cc1 = std::chrono::steady_clock::now();
                    for (const auto& op : plan_ptr->ops) {
                        if (op.second) {
                            calvin_mgr->access_read(plan_ptr->txn.get(), op.first);
                            std::string payload = "ycsb_val_" + std::to_string(plan_ptr->seq_idx);
                            calvin_mgr->access_write(plan_ptr->txn.get(), op.first, payload.c_str(), payload.size());
                        } else {
                            calvin_mgr->access_read(plan_ptr->txn.get(), op.first);
                        }
                    }
                    auto t_proc0 = std::chrono::steady_clock::now();
                    if (config.spin_iters > 0) {
                        simulate_work(config.spin_iters);
                    }
                    auto t_proc1 = std::chrono::steady_clock::now();

                    calvin_mgr->validate(plan_ptr->txn.get());
                    calvin_mgr->commit(plan_ptr->txn.get());
                    auto t_end = std::chrono::steady_clock::now();

                    uint64_t blocking_ns = plan_ptr->txn->blocking_ns();
                    uint64_t proc_ns = static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(t_proc1 - t_proc0).count());
                    uint64_t cc_ns = static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>((t_proc0 - t_cc1) + (t_end - t_proc1)).count());

                    total_work_queue_ns.fetch_add(q_ns, std::memory_order_relaxed);
                    total_cc_blocking_ns.fetch_add(blocking_ns, std::memory_order_relaxed);
                    total_processing_ns.fetch_add(proc_ns, std::memory_order_relaxed);
                    total_cc_manager_ns.fetch_add(cc_ns, std::memory_order_relaxed);
                    committed_txns.fetch_add(1, std::memory_order_relaxed);
                }));
            }

            for (auto& fut : batch_futures) {
                fut.get();
            }
            scheduled += batch_len;
        }
    } else {
        // Partition config.txn_count evenly across worker threads by giving the first rem_txns
        // threads one extra transaction, then collect each worker's future and join them at the end.
        uint64_t base_txns = config.txn_count / config.threads;
        uint64_t rem_txns = config.txn_count % config.threads;
        std::vector<std::future<void>> worker_futures;
        worker_futures.reserve(config.threads);

        // Launch worker threads to execute transactions.
        for (uint32_t t = 0; t < config.threads; ++t) {
            uint64_t my_txns = base_txns + (t < rem_txns ? 1 : 0);
            worker_futures.push_back(pool.enqueue([&, t, my_txns]() {
                // Give each worker thread its own YCSBGenerator and PRNG with a unique thread-offset
                // seed so threads never share mutable RNG state (avoiding data races and locking)
                // while producing deterministic, independent Zipfian key streams.
                workload::YCSBGenerator ycsb(config.num_records, config.zipf_theta, 0.5, 1337ULL + t);
                std::mt19937_64 local_prng(9001ULL + t);
                std::uniform_int_distribution<int32_t> pct_dist(0, 99);

                // Each thread executes a fixed number of transactions.
                for (uint64_t i = 0; i < my_txns; ++i) {
                    auto txn_enqueue_time = std::chrono::steady_clock::now();
                    uint32_t txn_reads = num_reads;
                    uint32_t txn_writes = num_writes;
                    if (multi_part_mode) {
                        txn_reads = 8;
                        txn_writes = 8;
                    } else if (config.update_txn_pct >= 0) {
                        bool is_update = pct_dist(local_prng) < config.update_txn_pct;
                        txn_reads = is_update ? 5 : 10;
                        txn_writes = is_update ? 5 : 0;
                    }

                    auto chosen_parts = make_partition_picker(local_prng);

                    // Pre-generate this transaction's logical read/write keys once *before* the retry
                    // loop so aborted attempts retry the exact same keys rather than drawing fresh
                    // keys (which would artificially evade hot-key contention).
                    std::vector<uint64_t> read_keys;
                    std::vector<uint64_t> write_keys;
                    read_keys.reserve(txn_reads);
                    write_keys.reserve(txn_writes);
                    uint32_t op_idx = 0;
                    for (uint32_t op = 0; op < txn_reads; ++op, ++op_idx) {
                        read_keys.push_back(map_key_to_partition(ycsb.next_key(), chosen_parts, op_idx));
                    }
                    for (uint32_t op = 0; op < txn_writes; ++op, ++op_idx) {
                        write_keys.push_back(map_key_to_partition(ycsb.next_key(), chosen_parts, op_idx));
                    }

                    bool committed = false;
                    uint32_t streak = 0;
                    uint64_t abort_elapsed_ns = 0;

                    // Loop until the transaction is successfully committed.
                    while (!committed) {
                        auto attempt_start = std::chrono::steady_clock::now();
                        uint64_t attempt_queue_ns = (streak == 0)
                            ? static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(attempt_start - txn_enqueue_time).count())
                            : 0;

                        // Increment the attempted transaction counter.
                        attempted_txns.fetch_add(1, std::memory_order_relaxed);

                        // Assign a unique timestamp to the transaction and create a transaction context.
                        uint64_t current_ts = global_ts.fetch_add(1, std::memory_order_relaxed);
                        storage::TxnContext txn(current_ts, current_ts);
                        bool aborted = false;

                        auto cc_exec_start = std::chrono::steady_clock::now();
                        // Perform read operations for the transaction.
                        for (uint64_t read_key : read_keys) {
                            auto* read_row = table.get_row(read_key);
                            if (read_row) {
                                if (cc_manager->access_read(&txn, read_row) == storage::TxnStatus::ABORTED) {
                                    aborted = true;
                                    break;
                                }
                            }
                        }

                        // Perform Read-Modify-Write (RMW) updates if read phase succeeded: each write
                        // reads the current row first (creating a read dependency / shared lock) and
                        // then stages the modified value, matching the VLDB '17 YCSB workload.
                        if (!aborted) {
                            for (uint64_t write_key : write_keys) {
                                auto* write_row = table.get_row(write_key);
                                if (write_row) {
                                    if (cc_manager->access_read(&txn, write_row) == storage::TxnStatus::ABORTED) {
                                        aborted = true;
                                        break;
                                    }
                                    std::string payload = "ycsb_val_" + std::to_string(i);
                                    if (cc_manager->access_write(&txn, write_row, payload.c_str(), payload.size()) == storage::TxnStatus::ABORTED) {
                                        aborted = true;
                                        break;
                                    }
                                }
                            }
                        }
                        auto proc_start = std::chrono::steady_clock::now();

                        if (!aborted && config.spin_iters > 0) {
                            simulate_work(config.spin_iters);
                        }
                        auto proc_end = std::chrono::steady_clock::now();

                        // Execution-phase abort: release partial locks, apply capped linear backoff
                        // to reduce livelock on hot keys, and charge the failed attempt to Abort/Retry time.
                        if (aborted) {
                            cc_manager->abort(&txn);
                            aborted_txns.fetch_add(1, std::memory_order_relaxed);
                            ++streak;
                            uint32_t backoff_iters = std::min(streak * 1500U, 24000U);
                            simulate_work(backoff_iters);
                            auto attempt_end = std::chrono::steady_clock::now();
                            abort_elapsed_ns += static_cast<uint64_t>(
                                std::chrono::duration_cast<std::chrono::nanoseconds>(attempt_end - attempt_start).count());
                            continue;
                        }

                        auto val_start = std::chrono::steady_clock::now();
                        bool valid = (cc_manager->validate(&txn) == storage::TxnStatus::RUNNING);
                        auto val_end = std::chrono::steady_clock::now();

                        if (valid) {
                            // For multi-partition runs (Fig. 4), execute a real loopback TCP 2PC round
                            // *while holding validation/lock state* before commit() releases locks,
                            // capturing the lock-hold amplification that 2PC causes in distributed DBs.
                            uint64_t twopc_ns = 0;
                            if (multi_part_mode && config.partitions_accessed > 1) {
                                auto t2_start = std::chrono::steady_clock::now();
                                transport::TwoPhaseCommitCoordinator coord(current_ts, coord_socket.get());
                                for (uint32_t p : chosen_parts) {
                                    coord.add_participant(p + 1);
                                }
                                {
                                    std::lock_guard<std::mutex> lk(pending_mutex);
                                    pending_2pc[current_ts] = Pending2PC{&coord, static_cast<uint32_t>(chosen_parts.size()), 0};
                                }
                                coord.send_prepare_all();
                                {
                                    std::unique_lock<std::mutex> lk(pending_mutex);
                                    pending_cv.wait(lk, [&]() {
                                        auto it = pending_2pc.find(current_ts);
                                        return it == pending_2pc.end() || it->second.acks >= it->second.expected_acks;
                                    });
                                    pending_2pc.erase(current_ts);
                                }
                                coord.execute_decision();
                                auto t2_end = std::chrono::steady_clock::now();
                                twopc_ns = static_cast<uint64_t>(
                                    std::chrono::duration_cast<std::chrono::nanoseconds>(t2_end - t2_start).count());
                            }

                            auto com_start = std::chrono::steady_clock::now();
                            cc_manager->commit(&txn);
                            auto com_end = std::chrono::steady_clock::now();

                            uint64_t blocking_ns = txn.blocking_ns();
                            uint64_t proc_ns = static_cast<uint64_t>(
                                std::chrono::duration_cast<std::chrono::nanoseconds>(proc_end - proc_start).count());
                            uint64_t cc_total_ns = static_cast<uint64_t>(
                                std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    (proc_start - cc_exec_start) + (val_end - val_start) + (com_end - com_start)).count());
                            uint64_t cc_mgr_ns = (cc_total_ns > blocking_ns) ? (cc_total_ns - blocking_ns) : 0;

                            total_work_queue_ns.fetch_add(attempt_queue_ns, std::memory_order_relaxed);
                            total_processing_ns.fetch_add(proc_ns, std::memory_order_relaxed);
                            total_cc_blocking_ns.fetch_add(blocking_ns, std::memory_order_relaxed);
                            total_cc_manager_ns.fetch_add(cc_mgr_ns, std::memory_order_relaxed);
                            total_abort_ns.fetch_add(abort_elapsed_ns, std::memory_order_relaxed);
                            total_twopc_ns.fetch_add(twopc_ns, std::memory_order_relaxed);

                            committed_txns.fetch_add(1, std::memory_order_relaxed);
                            committed = true;
                            streak = 0;
                        } else {
                            // Validation-phase abort: release validation locks, back off linearly,
                            // and accumulate the wasted attempt duration into Abort/Retry latency.
                            cc_manager->abort(&txn);
                            aborted_txns.fetch_add(1, std::memory_order_relaxed);
                            ++streak;
                            uint32_t backoff_iters = std::min(streak * 1500U, 24000U);
                            simulate_work(backoff_iters);
                            auto attempt_end = std::chrono::steady_clock::now();
                            abort_elapsed_ns += static_cast<uint64_t>(
                                std::chrono::duration_cast<std::chrono::nanoseconds>(attempt_end - attempt_start).count());
                        }
                    }
                }
            }));
        }

        for (auto& fut : worker_futures) {
            fut.get();
        }
    }

    auto end_time = std::chrono::high_resolution_clock::now();

    if (net_running.load()) {
        net_running.store(false);
        if (coord_socket) coord_socket->stop();
        for (auto& ps : part_sockets) {
            if (ps) ps->stop();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        if (demux_thread.joinable()) demux_thread.join();
        for (auto& pt : part_threads) {
            if (pt.joinable()) pt.join();
        }
    }
    double duration_sec = std::chrono::duration<double>(end_time - start_time).count();

    uint64_t total_attempts = attempted_txns.load();
    double throughput = static_cast<double>(committed_txns.load()) / duration_sec;
    double abort_rate = total_attempts > 0
        ? static_cast<double>(aborted_txns.load()) / total_attempts * 100.0
        : 0.0;

    std::cout << "\n=================================================\n";
    std::cout << "               BENCHMARK RESULTS                 \n";
    std::cout << "=================================================\n";
    std::cout << " Execution Time   : " << std::fixed << std::setprecision(4) << duration_sec << " sec\n";
    std::cout << " Committed Txns   : " << committed_txns.load() << "\n";
    std::cout << " Aborted Retries  : " << aborted_txns.load() << "\n";
    std::cout << " Attempted Txns   : " << total_attempts << "\n";
    uint64_t committed_count = committed_txns.load();
    double committed_d = committed_count > 0 ? static_cast<double>(committed_count) : 1.0;

    std::cout << " Abort Rate       : " << std::fixed << std::setprecision(2) << abort_rate << " %\n";
    std::cout << " Throughput       : " << std::fixed << std::setprecision(2) << throughput << " txns/sec\n";
    std::cout << " Avg Processing   : " << std::fixed << std::setprecision(3) << (static_cast<double>(total_processing_ns.load()) / committed_d / 1000.0) << " us\n";
    std::cout << " Avg CC Blocking  : " << std::fixed << std::setprecision(3) << (static_cast<double>(total_cc_blocking_ns.load()) / committed_d / 1000.0) << " us\n";
    std::cout << " Avg CC Manager   : " << std::fixed << std::setprecision(3) << (static_cast<double>(total_cc_manager_ns.load()) / committed_d / 1000.0) << " us\n";
    std::cout << " Avg Work Queue   : " << std::fixed << std::setprecision(3) << (static_cast<double>(total_work_queue_ns.load()) / committed_d / 1000.0) << " us\n";
    std::cout << " Avg Abort/Retry  : " << std::fixed << std::setprecision(3) << (static_cast<double>(total_abort_ns.load()) / committed_d / 1000.0) << " us\n";
    std::cout << " Avg 2PC/Network  : " << std::fixed << std::setprecision(3) << (static_cast<double>(total_twopc_ns.load()) / committed_d / 1000.0) << " us\n";
    std::cout << "=================================================\n";

    return 0;
}
