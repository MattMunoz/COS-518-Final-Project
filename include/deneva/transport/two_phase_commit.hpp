#pragma once

#include "deneva/transport/message.hpp"
#include "deneva/transport/socket_manager.hpp"
#include "deneva/storage/txn_context.hpp"
#include <unordered_set>
#include <mutex>

namespace deneva::transport {

// Lifecycle states for a two-phase-commit coordinator.
enum class TwoPhaseState : uint8_t {
    INIT,
    PREPARING,
    PREPARED,
    COMMITTING,
    COMMITTED,
    ABORTING,
    ABORTED
};

// Collects participant votes and broadcasts the final 2PC decision.
class TwoPhaseCommitCoordinator {
public:
    TwoPhaseCommitCoordinator(uint64_t txn_id, SocketManager* socket_mgr);

    // Registers a participant expected to vote in phase one.
    void add_participant(uint32_t node_id);

    // Broadcasts prepare requests and starts phase one.
    bool send_prepare_all();

    // Records a participant vote and sets abort if it votes no.
    void receive_prepare_ack(uint32_t node_id, bool vote_yes);

    // Broadcasts commit only when every participant ACKs and no abort is set.
    void execute_decision();

    TwoPhaseState state() const { return state_; }

private:
    uint64_t txn_id_{0};
    SocketManager* socket_mgr_{nullptr};
    
    std::mutex state_mutex_;
    TwoPhaseState state_{TwoPhaseState::INIT};
    
    std::unordered_set<uint32_t> participants_;
    std::unordered_set<uint32_t> prepare_acks_;
    bool global_abort_{false};
};

} // namespace deneva::transport
