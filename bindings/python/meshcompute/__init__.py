"""Explicit deployments, asynchronous runtime clients, and collective arrays."""

from .client import (
    connect,
    connect_async,
    Cluster,
    TaskFuture,
    JobArray,
    WorkflowFuture,
    Artifacts,
    RemoteTaskError,
    BatchError,
)
from .deployment import Deployment, Operation, write_manifest
from .arrays import group, Group, DistributedArray, Tensor
from ._core import (
    MeshError,
    ProtocolError,
    AuthenticationError,
    ConnectionError,
    RequestCancelled,
    GroupFailed,
)

__version__ = "1.0.0"
__all__ = [
    "connect",
    "connect_async",
    "Cluster",
    "TaskFuture",
    "JobArray",
    "WorkflowFuture",
    "Artifacts",
    "RemoteTaskError",
    "BatchError",
    "Deployment",
    "Operation",
    "write_manifest",
    "group",
    "Group",
    "DistributedArray",
    "Tensor",
    "MeshError",
    "ProtocolError",
    "AuthenticationError",
    "ConnectionError",
    "RequestCancelled",
    "GroupFailed",
]
