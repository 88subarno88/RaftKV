#include "raftkv/raft.hpp"

namespace raftkv {

void Raft::on_election_timeout() {
    //Leaders don't time out (they send heartbeats)
    if (role_ == Role::Leader) {
        return;
    }
    // Become candidate: bumps term, self-votes, persists, resets the timer and
    // sends RequestVote to every peer. It is the only place that solicits
    // votes; a second round here would let one peer's grant count twice.
    become_candidate();
}

RequestVoteReply Raft::handle_request_vote(const RequestVoteArgs& a) {
    // Step down immediately if we see a higher term
    if (a.term > hard_.current_term) {
        become_follower(a.term, std::nullopt);
    }
    // Initialize reply
    RequestVoteReply r;
    r.term = hard_.current_term;
    r.vote_granted = false;
    // Reject stale candidates outright
    if (a.term < hard_.current_term) {
        return r;
    }
    // Can we vote for them? ( haven't voted yet, or already voted for them)
    bool can_vote = !hard_.voted_for.has_value() || hard_.voted_for == a.candidate_id;

    // Check-> Are they at least as up-to-date as us?
    if (can_vote && log_is_up_to_date(a.last_log_index, a.last_log_term)) {
        hard_.voted_for = a.candidate_id;
        persist_hard_state();      // must be durable before replying yes
        reset_election_timer();    // saw a valid candidate, defer own election
        r.vote_granted = true;
    }
    return r;
}

} 