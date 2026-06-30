from typing import Protocol

import grpc
from google.protobuf import empty_pb2

from raft import raft_pb2, raft_pb2_grpc
from raft.types import (
    AppendEntries,
    AppendReply,
    LogEntry,
    VoteReply,
    VoteRequest,
)


class RaftNodeProtocol(Protocol):
    """Protocol defining the interface required by gRPC servicers."""

    commit_index: int

    def request_vote(self, req: VoteRequest) -> VoteReply: ...

    def append_entries(self, req: AppendEntries) -> AppendReply: ...

    def submit_command(self, command: str) -> bool: ...

    def get_leader_redirect(self) -> raft_pb2.LeaderRedirect | None: ...

    def get_committed_entries(self) -> list[LogEntry]: ...


class RaftNodeServicer(raft_pb2_grpc.RaftNodeServicer):  # type: ignore[misc]
    def __init__(self, node: RaftNodeProtocol) -> None:
        self._node = node

    def RequestVote(
        self, request: raft_pb2.VoteRequest, context: grpc.ServicerContext
    ) -> raft_pb2.VoteReply:
        req = VoteRequest(
            term=request.term,
            candidate_id=request.candidate_id,
            last_log_index=request.last_log_index,
            last_log_term=request.last_log_term,
        )
        reply = self._node.request_vote(req)
        return raft_pb2.VoteReply(
            term=reply.term, vote_granted=reply.vote_granted
        )

    def AppendEntries(
        self,
        request: raft_pb2.AppendEntriesRequest,
        context: grpc.ServicerContext,
    ) -> raft_pb2.AppendEntriesReply:
        entries = [
            LogEntry(term=e.term, index=e.index, command=e.command)
            for e in request.entries
        ]
        req = AppendEntries(
            term=request.term,
            leader_id=request.leader_id,
            prev_log_index=request.prev_log_index,
            prev_log_term=request.prev_log_term,
            entries=entries,
            leader_commit=request.leader_commit,
        )
        reply = self._node.append_entries(req)
        return raft_pb2.AppendEntriesReply(
            term=reply.term,
            success=reply.success,
            match_index=reply.match_index,
        )


class RaftClientServicer(raft_pb2_grpc.RaftClientServicer):  # type: ignore[misc]
    def __init__(self, node: RaftNodeProtocol) -> None:
        self._node = node

    def PublishData(
        self,
        request: raft_pb2.PublishDataRequest,
        context: grpc.ServicerContext,
    ) -> raft_pb2.PublishDataResponse:
        command = (
            f"{request.key}:{request.value}" if request.key else request.value
        )
        success = self._node.submit_command(command)

        if success:
            return raft_pb2.PublishDataResponse(
                success=True, message="Command committed"
            )

        redirect = self._node.get_leader_redirect()
        return raft_pb2.PublishDataResponse(
            success=False, message="Not leader or no quorum", redirect=redirect
        )

    def GetData(
        self, request: empty_pb2.Empty, context: grpc.ServicerContext
    ) -> raft_pb2.GetDataResponse:
        committed_entries = self._node.get_committed_entries()

        entries = [
            raft_pb2.LogEntry(term=e.term, index=e.index, command=e.command)
            for e in committed_entries
        ]

        redirect = self._node.get_leader_redirect()

        return raft_pb2.GetDataResponse(
            entries=entries,
            commit_index=self._node.commit_index,
            redirect=redirect,
        )
