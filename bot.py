"""Точка входа для Railway: worker: python bot.py"""
import asyncio

from inflow_scanner_v4_full import main

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
