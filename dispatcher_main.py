"""NexusAi Kafka Dispatcher entrypoint."""

import asyncio
import logging
import pathlib

from dotenv import load_dotenv


def main() -> None:
    load_dotenv(pathlib.Path(__file__).parent / ".env", override=False)
    from dispatcher.consumer import run_dispatcher

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_dispatcher())


if __name__ == "__main__":
    main()

