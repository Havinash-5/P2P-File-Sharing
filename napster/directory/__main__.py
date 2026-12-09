"""Run the directory server:  python -m napster.directory

Environment: DB_PATH (default data/directory/directory.db), HOST (0.0.0.0), PORT (8000).
"""

import logging
import os

import uvicorn

from napster.directory.app import create_app


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    app = create_app(os.environ.get("DB_PATH", "data/directory/directory.db"))
    uvicorn.run(app, host=os.environ.get("HOST", "0.0.0.0"), port=int(os.environ.get("PORT", "8000")),
                access_log=False, log_level="warning")


if __name__ == "__main__":
    main()
