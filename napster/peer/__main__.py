"""Run a peer:  python -m napster.peer

Environment: PEER_ID, PORT (8000), HOST (0.0.0.0), ADVERTISE_URL, DIRECTORY_URL,
SHARED_DIR, DATA_DIR, CORRUPT, RATE_LIMIT_MIBPS, AUTO_RESUME, plus any Settings field.
"""

import logging
import os

import uvicorn

from napster.peer.server import PeerConfig, create_peer_app


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # one line per request is too noisy
    app = create_peer_app(PeerConfig.from_env())
    uvicorn.run(app, host=os.environ.get("HOST", "0.0.0.0"), port=int(os.environ.get("PORT", "8000")),
                access_log=False, log_level="warning")


if __name__ == "__main__":
    main()
