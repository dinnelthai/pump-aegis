"""Yellowstone Dragon's Mouth gRPC client stub (`GeyserStub`)."""

import grpc
from . import geyser_pb2 as geyser__pb2

_METHODS = (
    ("Subscribe", "stream_stream", "SubscribeRequest", "SubscribeUpdate"),
    ("SubscribeDeshred", "stream_stream", "SubscribeDeshredRequest", "SubscribeUpdateDeshred"),
    ("SubscribeGossip", "unary_stream", "SubscribeGossipRequest", "SubscribeUpdateGossip"),
    ("SubscribeReplayInfo", "unary_unary", "SubscribeReplayInfoRequest", "SubscribeReplayInfoResponse"),
    ("Ping", "unary_unary", "PingRequest", "PongResponse"),
    ("GetLatestBlockhash", "unary_unary", "GetLatestBlockhashRequest", "GetLatestBlockhashResponse"),
    ("GetBlockHeight", "unary_unary", "GetBlockHeightRequest", "GetBlockHeightResponse"),
    ("GetSlot", "unary_unary", "GetSlotRequest", "GetSlotResponse"),
    ("IsBlockhashValid", "unary_unary", "IsBlockhashValidRequest", "IsBlockhashValidResponse"),
    ("GetVersion", "unary_unary", "GetVersionRequest", "GetVersionResponse"),
)


class GeyserStub:
    def __init__(self, channel: grpc.Channel) -> None:
        for name, kind, req_cls, resp_cls in _METHODS:
            fn = getattr(channel, kind)
            setattr(
                self,
                name,
                fn(
                    f"/geyser.Geyser/{name}",
                    request_serializer=getattr(geyser__pb2, req_cls).SerializeToString,
                    response_deserializer=getattr(geyser__pb2, resp_cls).FromString,
                    _registered_method=True,
                ),
            )
