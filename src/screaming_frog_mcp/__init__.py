"""Package entry point.

Keep importing the package itself lightweight so shared-core modules can be used
without loading the MCP adapter. The console entry point still exposes main().
"""


def main():
    """Load and run the MCP server only when the entry point is invoked."""
    from .server import main as server_main

    return server_main()


__all__ = ["main"]
