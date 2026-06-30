from dataclasses import dataclass


@dataclass(frozen=True)
class NodeConfig:
    node_id: str
    host: str
    port: int

    @property
    def grpc_address(self) -> str:
        """gRPC address for this node."""
        return f"{self.host}:{self.port}"


NODES: list[NodeConfig] = [
    NodeConfig(node_id="node1", host="localhost", port=9001),
    NodeConfig(node_id="node2", host="localhost", port=9002),
    NodeConfig(node_id="node3", host="localhost", port=9003),
    NodeConfig(node_id="node4", host="localhost", port=9004),
]
