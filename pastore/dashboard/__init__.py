"""The read-only web dashboard of slots and resource asks: its own process, never loaded by the gateway or the dispatcher.

Depends on: pastore.policy and policy_fields, state (read-only), hosts, placement, manifest and spec, through its readers; pastore.gateway.server (the `Host` name check) and aiohttp for its server.
"""
