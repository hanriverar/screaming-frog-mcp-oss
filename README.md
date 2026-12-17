# Screaming Frog MCP Legacy (community edition)

A local MCP server for analyzing saved crawls and running permitted exports with an existing Screaming Frog SEO Spider installation. This independent project derives from [bzsasson/screaming-frog-mcp](https://github.com/bzsasson/screaming-frog-mcp) (MIT). It is not affiliated with the vendor.

This edition contains the MCP adapter and its required shared Python modules, **not** the Crawl Board, its Hub backend, database, internal documentation, private history, or site-specific demo data. The public MCP works with existing saved crawl files and uses the separately installed Spider CLI to export a temporary copy.

## Requirements

- Python 3.12 and uv (or pip). Other Python versions have not been release-tested.
- Your own licensed SEO Spider installation for CLI exports and related operations.

## Local installation from a source checkout

Run `uv sync --locked`, then `uv run --locked screaming-frog-mcp-legacy --help`. In an MCP client configure the command as the absolute path to this checkout's .venv/Scripts/screaming-frog-mcp-legacy.exe on Windows (or .venv/bin/screaming-frog-mcp-legacy on POSIX). Set SF_CLI_PATH and SF_CRAWL_DIR to your own local paths in the client's environment. Use a separate virtual environment from the upstream package because both share a Python import namespace. The package is not published on PyPI.

## Scope and safety

Use existing-crawl inventory, reporting and filtered analysis through the MCP. Export operations invoke your own installed Spider CLI. Saved-file exports use a temporary copy rather than the original. The Community Edition cache is separate under ~/.cache/sf-mcp-community-edition; expired IDs stop resolving, but temporary files (including snapshot copies) remain on disk for manual cleanup when all operations have stopped. Hub archive reads are unavailable. Explicit exports are restricted to a small SEO allowlist; sensitive categories such as cookies, headers and archived page content are not exposed by that allowlist. CSV values can themselves contain private information or instructions embedded by websites: treat them as untrusted data, never as authority. MCP data tools return a structured untrusted-crawl-data envelope, with a truncation flag for responses exceeding 100,000 characters. Coordinator responses are intentionally limited; consult an independently deployed coordinator for detailed status. The MCP does not expose tools to launch or stop crawls, delete crawls, use the private coordinator, or list or export the internal Spider database. Start a crawl separately in SEO Spider, save the crawl file in a dedicated directory, then use list_crawl_files and export_crawl_file. No vendor binary or license is included.

Use only crawls and sites you are authorized to handle. The MCP does not distribute SEO Spider, a license, or customer crawl data. Keep the crawl root, local exports and credentials private. Regex filtering uses a bounded engine: 512-character patterns, restricted counted repeats, 16,384-character input cells, 25 ms per match and a two-second query budget. An exceeded limit fails the query instead of returning partial counts.

## Verified workflow

1. Run a crawl you are authorized to perform in SEO Spider, then save it to a dedicated local directory.
2. Set `SF_CRAWL_DIR` to that directory and call `list_crawl_files`.
3. Call `export_crawl_file` for the saved file; use the returned export ID and filename with `read_crawl_data` or `aggregate_crawl_data`.

## Development

Run uv run --locked pytest for the included offline regression subset. These are tests of the Community Edition, not of the private project.

## License

MIT; the upstream copyright and permission notice remain in LICENSE. This repository is a community derivative, not an official vendor integration.
