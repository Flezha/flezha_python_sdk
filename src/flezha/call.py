"""A graph's call to another relay, and the outcome that comes back.

A ``call(...)`` end sends each value its chain yields to another relay; the
outcome arrives later as a :class:`Response` on the caller's Response channel,
whose payload is the JSON envelope the core reads for :func:`response_decoder`.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from .errors import FlezhaError

__all__ = ["Response", "Routed", "call_link", "response_decoder"]

Req = TypeVar("Req")
Ans = TypeVar("Ans")


@dataclass(frozen=True, slots=True)
class Response(Generic[Req, Ans]):
    """The outcome of one call.

    ``request`` is the request as the call end wrote it, decoded back. Exactly
    one of ``value`` (the callee's answer) and ``error`` (what ended the call,
    ``call.timeout`` among them) is set; ``ok`` tells which. ``target`` is the
    callee's instance id and ``created`` whether this call started it.
    """

    request: Req
    target: str
    created: bool
    value: Ans | None = None
    error: FlezhaError | None = None

    @property
    def ok(self) -> bool:
        """Whether the callee answered; ``value`` then holds the answer."""
        return self.error is None


@dataclass(frozen=True, slots=True)
class Routed:
    """One request of a routed end: the relay and entry channel it goes to,
    the key that chooses a partition group's member, and the value, which is
    all the call sends. A Response's request holds only that value."""

    relay: str
    channel: str
    value: Any
    key: str | None = None

    @classmethod
    def from_tool(
        cls, callable: Sequence[dict[str, Any]], name: str, arguments: dict[str, Any]
    ) -> Routed:
        """The request a model's tool call names: the entry of ``callable``
        (as :meth:`~flezha.ctx.Ctx.callable` gives it) called ``name``, its
        ``arguments`` split into relay, key and value as the MCP endpoint
        splits them. A name ``callable`` does not hold raises
        ``relay.not_allowed``."""
        entry = next((c for c in callable if c["name"] == name), None)
        if entry is None:
            only = ", ".join(dict.fromkeys(c["factory"] for c in callable))
            raise FlezhaError("relay.not_allowed", {"target": name, "only": only})
        rest = dict(arguments)
        relay, key = rest.pop("relay", None), rest.pop("key", None)
        argument = entry["argument"]
        return cls(
            relay if isinstance(relay, str) else "",
            entry["channel"],
            rest if argument is None else rest.get(argument),
            key if isinstance(key, str) else None,
        )


def call_link(
    target: str | None,
    factory: str | None,
    deadline_ms: int,
    create: bool,
    channel: str | None,
    answer_channel: str | None,
    response: str,
    only: Sequence[str] | None = None,
) -> dict[str, Any]:
    """The ``call`` link the core reads, its Response channel named ``response``."""
    link: dict[str, Any] = {"link": "call"}
    if target is not None:
        link["target"] = target
    if factory is not None:
        link["factory"] = factory
    if only is not None:
        link["only"] = list(only)
    link.update(deadline_ms=deadline_ms, create=create)
    if channel is not None:
        link["channel"] = channel
    if answer_channel is not None:
        link["answer_channel"] = answer_channel
    link["response"] = response
    return link


def response_decoder(
    decode: Callable[[Any], Any], routed: bool = False
) -> Callable[[Any], Response[Any, Any]]:
    """The Response channel's decoder: the core reads the envelope, then its
    request and its answer each go through ``decode``, the call's codec as
    ``input`` reads it, a routed end's request into a :class:`Routed` naming
    no relay. A payload that is no envelope raises
    ``call.malformed_response``."""
    from .native import load_extension

    module = load_extension()

    def decode_response(body: Any) -> Response[Any, Any]:
        try:
            target, created, request, value, error = module.response_decode(bytes(body))
        except module.NativeError as refused:
            raise FlezhaError.from_document(str(refused)) from refused
        sent = Routed("", "", decode(request)) if routed else decode(request)
        if error is not None:
            return Response(sent, target, created, error=FlezhaError.from_document(error))
        return Response(sent, target, created, value=decode(value))

    return decode_response
