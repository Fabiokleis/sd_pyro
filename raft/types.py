from dataclasses import dataclass
from enum import Enum


class NodeRole(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    term: int
    index: int
    command: str


@dataclass
class VoteRequest:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass
class VoteReply:
    term: int
    vote_granted: bool


@dataclass
class AppendEntries:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[LogEntry]
    leader_commit: int


@dataclass
class AppendReply:
    term: int
    success: bool
    match_index: int


@dataclass
class PeerState:
    node_id: str
    next_index: int = 1
    match_index: int = 0
    catching_up: bool = False

    def get_prev_log_info(self, log: list[LogEntry]) -> tuple[int, int]:
        prev_index = self.next_index - 1
        prev_term = log[prev_index - 1].term if prev_index > 0 else 0
        return prev_index, prev_term

    def get_entries_to_send(self, log: list[LogEntry]) -> list[LogEntry]:
        return log[self.next_index - 1 :]

    def is_up_to_date(self, log_length: int) -> bool:
        return self.match_index >= log_length

    def needs_catch_up(self, log_length: int) -> bool:
        return not self.is_up_to_date(log_length) and not self.catching_up

    def on_success(self, new_match_index: int) -> None:
        self.match_index = max(self.match_index, new_match_index)
        self.next_index = self.match_index + 1

    def on_failure(self) -> None:
        self.next_index = max(1, self.next_index - 1)
