"""PolyBench benchmark engine.

One run measures one cell of the benchmark matrix: (engine, workload, physical
profile, concurrency, cache state). The harness is closed-loop: `concurrency`
clients, each with its own connection, issue the next operation as soon as the
previous one completes. Clients are threads spread over worker processes so the
Python interpreter is never the bottleneck, and every process reports how busy it
was, so a client-bound run is flagged rather than silently published.
"""

__version__ = "0.3.0"
