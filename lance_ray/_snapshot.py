"""Compare the manifest supplied by a PyLance 15 dataset handle."""

from functools import lru_cache
from hashlib import sha256
from typing import Any

from google.protobuf import (  # type: ignore[import-untyped]
    descriptor_pb2,
    descriptor_pool,
    message_factory,
)


@lru_cache(maxsize=1)
def _manifest_type() -> Any:
    # Decode only collections whose iteration order is not part of the Lance
    # format. Protobuf retains every other field, including unknown fields.
    file = descriptor_pb2.FileDescriptorProto(name="lance_ray_snapshot.proto")
    manifest = file.message_type.add(name="Manifest")
    field = descriptor_pb2.FieldDescriptorProto
    for name, number, child_name, metadata in (
        ("fields", 1, "Field", 10),
        ("fragments", 2, "DataFragment", 16),
    ):
        child = file.message_type.add(name=child_name)
        child.field.add(
            name="metadata",
            number=metadata,
            label=field.LABEL_REPEATED,
            type=field.TYPE_BYTES,
        )
        manifest.field.add(
            name=name,
            number=number,
            label=field.LABEL_REPEATED,
            type=field.TYPE_MESSAGE,
            type_name=child_name,
        )
    for name, number in (
        ("schema_metadata", 5),
        ("config", 16),
        ("bases", 18),
        ("table_metadata", 19),
    ):
        manifest.field.add(
            name=name, number=number, label=field.LABEL_REPEATED, type=field.TYPE_BYTES
        )
    pool = descriptor_pool.DescriptorPool()
    pool.Add(file)
    descriptor = pool.FindMessageTypeByName("Manifest")
    if hasattr(message_factory, "GetMessageClass"):
        return message_factory.GetMessageClass(descriptor)
    return message_factory.MessageFactory(pool).GetPrototype(descriptor)


def manifest_digest(payload: bytes) -> bytes:
    # PyLance serializes the loaded manifest for IPC. Map entries and base paths
    # (keyed by base ID) can appear in a different order on each serialization.
    view = _manifest_type().FromString(payload)
    for entries in (view.schema_metadata, view.config, view.bases, view.table_metadata):
        entries.sort()
    for field in view.fields:
        field.metadata.sort()
    for fragment in view.fragments:
        fragment.metadata.sort()
    return sha256(view.SerializeToString(deterministic=True)).digest()
