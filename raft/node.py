import concurrent.futures
import logging
import random
import threading
from concurrent.futures import ThreadPoolExecutor

import grpc

from raft import raft_pb2, raft_pb2_grpc
from raft.config import NodeConfig
from raft.grpc_servicers import RaftClientServicer, RaftNodeServicer
from raft.types import (
    AppendEntries,
    AppendReply,
    LogEntry,
    NodeRole,
    PeerState,
    VoteReply,
    VoteRequest,
)

_ELECTION_TIMEOUT_MIN = 0.150
_ELECTION_TIMEOUT_MAX = 0.300
_HEARTBEAT_INTERVAL = 0.100


class RaftNode:
    def __init__(self, config: NodeConfig, peers: list[NodeConfig]) -> None:
        self.config = config
        self.peers = [p for p in peers if p.node_id != config.node_id]

        self.current_term: int = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []

        self.role: NodeRole = NodeRole.FOLLOWER
        self.commit_index: int = 0
        self.current_leader_id: str | None = None
        self.current_leader_address: str | None = None

        self.peer_states: dict[str, PeerState] = {
            p.node_id: PeerState(node_id=p.node_id) for p in self.peers
        }
        self._catchup_inflight: set[str] = set()

        self._grpc_server: grpc.Server | None = None
        self._server_thread: threading.Thread | None = None

        self._lock = threading.Lock()
        self._commit_condition = threading.Condition(self._lock)
        self._reset_event = threading.Event()
        self._stop_event = threading.Event()
        self._election_thread: threading.Thread | None = None

        self._logger = logging.getLogger(f"raft.{config.node_id}")

    @property
    def node_id(self) -> str:
        return self.config.node_id

    def start(self) -> None:
        self._stop_event.clear()
        
        # Create gRPC server
        self._grpc_server = grpc.server(ThreadPoolExecutor(max_workers=10))
        
        # Add servicers
        raft_pb2_grpc.add_RaftNodeServicer_to_server(
            RaftNodeServicer(self), self._grpc_server
        )
        raft_pb2_grpc.add_RaftClientServicer_to_server(
            RaftClientServicer(self), self._grpc_server
        )
        
        # Bind to address
        self._grpc_server.add_insecure_port(self.config.grpc_address)
        
        # Start server in background thread
        self._server_thread = threading.Thread(
            target=self._grpc_server.start,
            daemon=True,
            name=f"grpc-server-{self.node_id}",
        )
        self._server_thread.start()

        # Start election timer thread
        self._election_thread = threading.Thread(
            target=self._election_timer_loop,
            daemon=True,
            name=f"election-{self.node_id}",
        )
        self._election_thread.start()
        self._logger.info("started grpc_address=%s", self.config.grpc_address)

    def stop(self) -> None:
        self._stop_event.set()
        self._reset_event.set()
        if self._grpc_server is not None:
            self._grpc_server.stop(grace=1.0)
            self._grpc_server.wait_for_termination()

    def _reset_election_timer(self) -> None:
        self._reset_event.set()

    def _election_timer_loop(self) -> None:
        while not self._stop_event.is_set():
            timeout = random.uniform(
                _ELECTION_TIMEOUT_MIN, _ELECTION_TIMEOUT_MAX
            )
            got_reset = self._reset_event.wait(timeout=timeout)
            self._reset_event.clear()
            if not got_reset and not self._stop_event.is_set():
                self._start_election()


    def _cluster_size(self) -> int:
        return 4

    def _majority_threshold(self) -> int:
        return 3

    def _start_election(self) -> None:
        with self._lock:
            if self.role == NodeRole.LEADER:
                return
            self.role = NodeRole.CANDIDATE
            self.current_term += 1
            self.voted_for = self.node_id
            term = self.current_term
            last_log_index = len(self.log)
            last_log_term = self.log[-1].term if self.log else 0

        self._logger.info("term=%d  CANDIDATE  starting election", term)

        peer_votes, responded = self._gather_votes(
            term, last_log_index, last_log_term
        )
        total_votes = 1 + peer_votes
        majority = self._majority_threshold()

        with self._lock:
            if self.role == NodeRole.CANDIDATE and self.current_term == term:
                if total_votes >= majority:
                    self._logger.info(
                        "term=%d  LEADER  won election (%d/%d votes)",
                        term,
                        total_votes,
                        len(self.peers) + 1,
                    )
                    self._become_leader()
                elif responded == 0:
                    self._logger.debug(
                        "term=%d  no peers reachable, retrying", term
                    )
                    self.role = NodeRole.FOLLOWER
                else:
                    self._logger.info(
                        "term=%d  FOLLOWER  lost election"
                        " (%d/%d votes, need %d)",
                        term,
                        total_votes,
                        len(self.peers) + 1,
                        majority,
                    )
                    self.role = NodeRole.FOLLOWER

    def _gather_votes(
        self, term: int, last_log_index: int, last_log_term: int
    ) -> tuple[int, int]:
        with concurrent.futures.ThreadPoolExecutor() as executor:
            futures = [
                executor.submit(
                    self._request_vote_from,
                    peer,
                    term,
                    last_log_index,
                    last_log_term,
                )
                for peer in self.peers
            ]
            results = [f.result() for f in futures]
        granted = sum(1 for v, _ in results if v)
        responded = sum(1 for _, r in results if r)
        return granted, responded

    def _request_vote_from(
        self,
        peer: NodeConfig,
        term: int,
        last_log_index: int,
        last_log_term: int,
    ) -> tuple[bool, bool]:
        try:
            channel = grpc.insecure_channel(peer.grpc_address)
            try:
                stub = raft_pb2_grpc.RaftNodeStub(channel)
                request = raft_pb2.VoteRequest(
                    term=term,
                    candidate_id=self.node_id,
                    last_log_index=last_log_index,
                    last_log_term=last_log_term,
                )
                reply = stub.RequestVote(request, timeout=1.0)
                
                if reply.term > term:
                    with self._lock:
                        if reply.term > self.current_term:
                            self._become_follower(reply.term)
                    return False, True
                
                granted = reply.vote_granted
                self._logger.debug(
                    "term=%d  vote %s  from %s",
                    term,
                    "GRANTED" if granted else "DENIED",
                    peer.node_id,
                )
                return granted, True
            finally:
                channel.close()
        except Exception as exc:
            self._logger.debug(
                "term=%d  %s unreachable: %s", term, peer.node_id, exc
            )
            return False, False

    def _become_leader(self) -> None:
        self.role = NodeRole.LEADER
        self.current_leader_id = None
        self.current_leader_address = None

        for state in self.peer_states.values():
            state.next_index = len(self.log) + 1
            state.match_index = 0
            state.catching_up = False

        self._catchup_inflight = set()
        threading.Thread(
            target=self._heartbeat_loop,
            daemon=True,
            name=f"heartbeat-{self.node_id}",
        ).start()

    def _become_follower(self, new_term: int) -> None:
        self._logger.info(
            "term=%d  FOLLOWER  higher term=%d seen",
            self.current_term,
            new_term,
        )
        self.current_term = new_term
        self.role = NodeRole.FOLLOWER
        self.voted_for = None
        self._commit_condition.notify_all()


    def _heartbeat_loop(self) -> None:
        while not self._stop_event.is_set():
            with self._lock:
                if self.role != NodeRole.LEADER:
                    return
            self._send_heartbeat()
            self._stop_event.wait(timeout=_HEARTBEAT_INTERVAL)

    def _send_heartbeat(self) -> None:
        with self._lock:
            if self.role != NodeRole.LEADER:
                return
            term = self.current_term
            peers_snapshot = list(self.peers)

        with concurrent.futures.ThreadPoolExecutor() as executor:
            for peer in peers_snapshot:
                executor.submit(
                    self._send_heartbeat_to_peer,
                    peer,
                    term,
                )

    def _send_heartbeat_to_peer(
        self,
        peer: NodeConfig,
        term: int,
    ) -> None:
        try:
            with self._lock:
                if self.role != NodeRole.LEADER or self.current_term != term:
                    return
                
                peer_state = self.peer_states[peer.node_id]
                prev_idx, prev_term = peer_state.get_prev_log_info(self.log)
                leader_commit = self.commit_index
            
            channel = grpc.insecure_channel(peer.grpc_address)
            stub = raft_pb2_grpc.RaftNodeStub(channel)
            request = raft_pb2.AppendEntriesRequest(
                term=term,
                leader_id=self.node_id,
                prev_log_index=prev_idx,
                prev_log_term=prev_term,
                entries=[],
                leader_commit=leader_commit,
            )
            result = stub.AppendEntries(request, timeout=0.1)
            channel.close()
        except Exception:
            return

        with self._lock:
            if result.term > self.current_term:
                self._become_follower(result.term)
                return

            if self.role != NodeRole.LEADER or self.current_term != term:
                return

            peer_is_behind = not result.success or result.match_index < len(
                self.log
            )
            already_catching_up = peer.node_id in self._catchup_inflight

            if peer_is_behind and not already_catching_up:
                self._catchup_inflight.add(peer.node_id)
                self._logger.info(
                    "CATCH-UP START  peer=%s  match=%d  need=%d",
                    peer.node_id,
                    result.match_index,
                    len(self.log),
                )
                threading.Thread(
                    target=self._catch_up_peer,
                    args=(peer, term),
                    daemon=True,
                ).start()

    def _catch_up_peer(self, peer: NodeConfig, term: int) -> None:
        peer_state = self.peer_states[peer.node_id]
        
        while True:
            with self._lock:
                if self.role != NodeRole.LEADER or self.current_term != term:
                    peer_state.catching_up = False
                    return

                prev_idx, prev_term = peer_state.get_prev_log_info(self.log)
                entries = peer_state.get_entries_to_send(self.log)
                leader_commit = self.commit_index

            if not entries:
                with self._lock:
                    peer_state.catching_up = False
                    self._logger.info("CATCH-UP DONE  peer=%s", peer.node_id)
                return

            try:
                channel = grpc.insecure_channel(peer.grpc_address)
                stub = raft_pb2_grpc.RaftNodeStub(channel)
                request = raft_pb2.AppendEntriesRequest(
                    term=term,
                    leader_id=self.node_id,
                    prev_log_index=prev_idx,
                    prev_log_term=prev_term,
                    entries=[
                        raft_pb2.LogEntry(
                            term=e.term, index=e.index, command=e.command
                        )
                        for e in entries
                    ],
                    leader_commit=leader_commit,
                )
                result = stub.AppendEntries(request, timeout=1.0)
                channel.close()
            except Exception as exc:
                with self._lock:
                    peer_state.catching_up = False
                    self._logger.warning(
                        "CATCH-UP FAILED  peer=%s: %s", peer.node_id, exc
                    )
                return

            with self._lock:
                if self.role != NodeRole.LEADER or self.current_term != term:
                    peer_state.catching_up = False
                    return

                if result.term > self.current_term:
                    self._become_follower(result.term)
                    peer_state.catching_up = False
                    return

                if result.success:
                    peer_state.on_success(result.match_index)
                    self._commit_condition.notify_all()
                else:
                    peer_state.on_failure()
                    self._logger.info(
                        "CATCH-UP RETRY  peer=%s  next_index=%d",
                        peer.node_id,
                        peer_state.next_index,
                    )


    def _replicate_to_all(self) -> None:
        with self._lock:
            if self.role != NodeRole.LEADER:
                return
            term = self.current_term
            peers_snapshot = list(self.peers)

        for peer in peers_snapshot:
            threading.Thread(
                target=self._catch_up_peer,
                args=(peer, term),
                daemon=True,
            ).start()

    def _reconcile_log(
        self, prev_log_index: int, entries: list[LogEntry]
    ) -> list[LogEntry]:
        received: list[LogEntry] = []
        for i, entry in enumerate(entries):
            pos = prev_log_index + i
            if pos >= len(self.log):
                received = list(entries[i:])
                self.log.extend(received)
                return received
            if self.log[pos].term != entry.term:
                received = list(entries[i:])
                self.log[pos:] = received
                return received
        return received

    def _ack_count(self, target: int) -> int:
        return 1 + sum(
            1
            for state in self.peer_states.values()
            if state.match_index >= target
        )

    def _majority_acked(self, target: int) -> bool:
        if self.role != NodeRole.LEADER:
            return True
        return self._ack_count(target) >= self._majority_threshold()

    def _commit_if_majority(self, target: int, command: str) -> bool:
        acks = self._ack_count(target)
        majority = self._majority_threshold()
        if acks < majority:
            self._logger.warning("timeout  index=%d  %r", target, command)
            return False
        self.commit_index = max(self.commit_index, target)
        self._logger.info("COMMITTED    index=%d  %r", target, command)
        return True

    def submit_command(self, command: str) -> bool:
        with self._lock:
            if self.role != NodeRole.LEADER:
                return False
            entry = LogEntry(
                term=self.current_term,
                index=len(self.log) + 1,
                command=command,
            )
            self.log.append(entry)
            target = entry.index
        self._logger.info(
            "UNCOMMITTED  index=%d  term=%d  %r",
            entry.index,
            entry.term,
            command,
        )
        self._replicate_to_all()

        with self._commit_condition:
            self._commit_condition.wait_for(
                lambda: self._majority_acked(target), timeout=5.0
            )
            if self.role != NodeRole.LEADER:
                self._logger.warning(
                    "lost leadership  index=%d  %r", target, command
                )
                return False
            return self._commit_if_majority(target, command)

    def request_vote(self, req: VoteRequest) -> VoteReply:
        with self._lock:
            if req.term < self.current_term:
                self._logger.debug(
                    "vote DENIED  candidate=%s  stale term=%d (current=%d)",
                    req.candidate_id,
                    req.term,
                    self.current_term,
                )
                return VoteReply(term=self.current_term, vote_granted=False)

            if req.term > self.current_term:
                self._become_follower(req.term)

            my_last_log_index = len(self.log)
            my_last_log_term = self.log[-1].term if self.log else 0
            log_ok = req.last_log_term > my_last_log_term or (
                req.last_log_term == my_last_log_term
                and req.last_log_index >= my_last_log_index
            )
            can_vote = (
                self.voted_for is None or self.voted_for == req.candidate_id
            ) and log_ok

            if can_vote:
                self.voted_for = req.candidate_id
                self._reset_election_timer()
                self._logger.info(
                    "term=%d  vote GRANTED  candidate=%s",
                    req.term,
                    req.candidate_id,
                )
                return VoteReply(term=self.current_term, vote_granted=True)

            self._logger.info(
                "term=%d  vote DENIED  candidate=%s  voted_for=%s  log_ok=%s",
                req.term,
                req.candidate_id,
                self.voted_for,
                log_ok,
            )
            return VoteReply(term=self.current_term, vote_granted=False)

    def append_entries(self, req: AppendEntries) -> AppendReply:
        with self._lock:
            if req.term < self.current_term:
                return AppendReply(
                    term=self.current_term,
                    success=False,
                    match_index=len(self.log),
                )

            if req.term > self.current_term:
                self._become_follower(req.term)
            elif self.role == NodeRole.CANDIDATE:
                self.role = NodeRole.FOLLOWER

            self.current_leader_id = req.leader_id
            for peer in self.peers:
                if peer.node_id == req.leader_id:
                    self.current_leader_address = peer.grpc_address
                    break

            self._reset_election_timer()

            if req.prev_log_index > 0:
                if len(self.log) < req.prev_log_index:
                    return AppendReply(
                        term=self.current_term,
                        success=False,
                        match_index=len(self.log),
                    )
                if self.log[req.prev_log_index - 1].term != req.prev_log_term:
                    return AppendReply(
                        term=self.current_term,
                        success=False,
                        match_index=len(self.log),
                    )

            if req.entries:
                self._logger.info(
                    "AppendEntries  leader=%s  %d entr%s  prev_index=%d",
                    req.leader_id,
                    len(req.entries),
                    "y" if len(req.entries) == 1 else "ies",
                    req.prev_log_index,
                )
                received = self._reconcile_log(req.prev_log_index, req.entries)
                for entry in received:
                    self._logger.info(
                        "APPENDED     follower index=%d  term=%d  %r",
                        entry.index,
                        entry.term,
                        entry.command,
                    )
            else:
                self._logger.debug(
                    "HEARTBEAT    leader=%s  prev_index=%d  leader_commit=%d",
                    req.leader_id,
                    req.prev_log_index,
                    req.leader_commit,
                )

            if req.leader_commit > self.commit_index:
                old = self.commit_index
                self.commit_index = min(req.leader_commit, len(self.log))
                if self.commit_index > old:
                    self._logger.info("commit_index -> %d", self.commit_index)

            return AppendReply(
                term=self.current_term, success=True, match_index=len(self.log)
            )

    def get_leader_redirect(self) -> raft_pb2.LeaderRedirect | None:
        with self._lock:
            if self.role == NodeRole.LEADER:
                return None

            leader_id = self.current_leader_id or ""
            leader_address = self.current_leader_address or ""
            return raft_pb2.LeaderRedirect(
                leader_id=leader_id, leader_address=leader_address
            )

    def get_committed_entries(self) -> list[LogEntry]:
        with self._lock:
            return self.log[: self.commit_index]
