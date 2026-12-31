from graphlib import TopologicalSorter

from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.descriptor_pool import DescriptorPool


def _add_file_descriptor_set(pool: DescriptorPool, fds_bytes: bytes) -> None:
    """Adds the files of a serialized `FileDescriptorSet` to `pool`, each one after the
    files it imports.

    The files of an MCAP schema can come in any order, while a `DescriptorPool` rejects a
    file added before its imports.

    Args:
        pool (DescriptorPool): The pool to add the files to.
        fds_bytes (bytes): Serialized `FileDescriptorSet`, as found in the `data` of an
            MCAP schema.

    Raises:
        TypeError: If `pool` rejects a file, for example because one of its imports is
            neither in the set nor in `pool`.
        graphlib.CycleError: If the files import each other in a cycle.
    """
    files = FileDescriptorSet.FromString(fds_bytes).file
    imports = {file_proto.name: file_proto.dependency for file_proto in files}
    order = {
        name: position
        for position, name in enumerate(TopologicalSorter(imports).static_order())
    }
    for file_proto in sorted(files, key=lambda file_proto: order[file_proto.name]):
        pool.Add(file_proto)
