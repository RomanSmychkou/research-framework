from typing import Generic, TypeVar

T = TypeVar("T")


class Materialized(Generic[T]):
    def __init__(self, entity: T, session_hash: str) -> None:
        self._entity = entity
        self._session_hash = session_hash

    @property
    def entity(self) -> T:
        return self._entity

    @property
    def session_hash(self) -> str:
        return self._session_hash
