"""Child process for the SIGTERM test: in-process sim + the real `cmd_run` (real signal handlers)."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

from tcore.presentation import cli
from tcore.sim.exchange import serve
from tests.e2e.harness import make_sim, settings_for


async def main(db: Path) -> int:
    sim = make_sim()
    async with serve(sim) as ep:
        print("READY-TO-START", flush=True)
        code = await cli.cmd_run(settings_for(ep, db))
    print(f"EXIT {code}", flush=True)
    return code


if __name__ == "__main__":
    import logging

    logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(name)s %(message)s", force=True)
    raise SystemExit(asyncio.run(main(Path(sys.argv[1]))))
