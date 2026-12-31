"""Log every request with its timing, and add a tracing header.

    python examples/interceptors.py
"""

import os
import time

from stair_sdk import Client, ReplyView, RequestView


class Timing:
    def __init__(self) -> None:
        self.started: dict[int, float] = {}

    def on_request(self, request: RequestView) -> None:
        if not request.signed:  # signed object-store requests can't be changed
            request.headers["traceparent"] = f"00-{os.urandom(16).hex()}-{os.urandom(8).hex()}-01"
        self.started[id(request)] = time.monotonic()

    def on_reply(self, request: RequestView, reply: ReplyView) -> None:
        ms = (time.monotonic() - self.started.pop(id(request), time.monotonic())) * 1000
        # The token shows as "Bearer ***"; signed URLs carry a signature, so log only the path.
        url = request.url.split("?")[0]
        print(f"{request.operation} #{request.attempt} {request.method} {url} -> {reply.status} ({ms:.0f} ms)")


def main() -> None:
    with Client.connect(interceptors=[Timing()]) as client:
        client.table("orders").select().limit(1).execute()


if __name__ == "__main__":
    main()
