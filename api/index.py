"""Vercel serverless ASGI entrypoint forwarding to the main FastAPI app."""

from app.main import app  # noqa: F401
