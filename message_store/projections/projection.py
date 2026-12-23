from typing import Generic, TypeVar, Callable
from ..message_from_subscription import MessageFromSubscription

T = TypeVar("T")


class Projection(Generic[T]):
    def __init__(
        self,
        init: Callable[[], T],
        handlers: dict[str, Callable[[T, MessageFromSubscription], T]],
    ):
        self.handlers = handlers
        self._init = init
        self._entity = init()

    def reset(self) -> None:
        """Discards what was projected so far and goes back to the initial value"""
        self._entity = self._init()

    def restore(self, entity: T) -> None:
        """Continues from a previous result, e.g. one that was saved in a snapshot"""
        self._entity = entity

    def handle(self, type: str, message: MessageFromSubscription):
        if type in self.handlers:
            self._entity = self.handlers[type](self._entity, message)

    def get_result(self) -> T:
        return self._entity
