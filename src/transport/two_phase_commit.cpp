#include "deneva/transport/two_phase_commit.hpp"

namespace deneva::transport {

// Initializes transaction identity and delegates packet transport to SocketManager.
TwoPhaseCommitCoordinator::TwoPhaseCommitCoordinator(uint64_t txn_id, SocketManager* socket_mgr)
    : txn_id_(txn_id), socket_mgr_(socket_mgr) {}

// Registers a participant before prepare broadcast.
void TwoPhaseCommitCoordinator::add_participant(uint32_t node_id) {
    std::unique_lock<std::mutex> lock(state_mutex_);

    // insert the participant nodes
    participants_.insert(node_id);
}

// Broadcasts prepare and records the start of phase one.
bool TwoPhaseCommitCoordinator::send_prepare_all() {
    // Update prepare state while preventing concurrent vote or decision changes.
    std::unique_lock<std::mutex> lock(state_mutex_);
    state_ = TwoPhaseState::PREPARING;

    // Prepare packets carry only transaction identity and message type.
    Packet pkt;
    pkt.header.magic_num = 0x444E5641;
    pkt.header.type = MessageType::TWO_PHASE_PREPARE;
    pkt.header.txn_id = txn_id_;
    pkt.header.payload_size = 0;

    // A transport failure immediately makes the global decision abort.
    for (uint32_t node_id : participants_) {
        pkt.header.dest_node_id = node_id;

        // if there is a transportation failure among any participant, the coordinator will abort the transaction
        if (!socket_mgr_->send_packet(node_id, pkt)) {
            global_abort_ = true;
            return false;
        }
    }

    // if there is no transportation failure, the coordinator will wait for the participants to send their votes
    return true;
}

// Processes a participant vote and records that it has ACKed.
void TwoPhaseCommitCoordinator::receive_prepare_ack(uint32_t node_id, bool vote_yes) {
    std::unique_lock<std::mutex> lock(state_mutex_);

    // if any participant votes no, set the global abort to true and abort the transaction
    if (!vote_yes) {
        global_abort_ = true;
    }

    // record acknowledgement from the participant node, independent of vote and outcome
    prepare_acks_.insert(node_id);
}

// Broadcasts commit only after unanimous ACKs; otherwise broadcasts abort.
void TwoPhaseCommitCoordinator::execute_decision() {
    // compute and update the final state atomically.
    std::unique_lock<std::mutex> lock(state_mutex_);

   // ensure all participants have acked and no global abort was triggered
    bool all_acked = (prepare_acks_.size() == participants_.size());
    bool commit_decision = all_acked && !global_abort_;

    // Record the final decision state of the transaction coordinator.
    state_ = commit_decision ? TwoPhaseState::COMMITTING : TwoPhaseState::ABORTING;

    // Final packets carry transaction identity and no payload.
    Packet pkt;
    pkt.header.magic_num = 0x444E5641;
    pkt.header.type = commit_decision ? MessageType::TWO_PHASE_COMMIT : MessageType::TWO_PHASE_ABORT;
    pkt.header.txn_id = txn_id_;
    pkt.header.payload_size = 0;

    // send final decision to all of the participants
    for (uint32_t node_id : participants_) {
        pkt.header.dest_node_id = node_id;
        socket_mgr_->send_packet(node_id, pkt);
    }

    // record the final state of the transaction coordinator
    state_ = commit_decision ? TwoPhaseState::COMMITTED : TwoPhaseState::ABORTED;
}

} // namespace deneva::transport
