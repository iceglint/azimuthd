# trace-search

Search the local `qa.sqlite3` conversation history, including imported external sessions.
Queries do not scan native logs or download cold archives.

Local CLI: `trace-search threads "qa.sqlite3" --channel "#channel" --expand 2`.
Channel and profile filters accept IDs, names and configured aliases. Use
`trace-search --help` for options or `trace-search threads --sort recent` for
recent human conversations. To refresh history from Core, use
`azimuth-history project`; to rebuild a clean snapshot without dropping
historical human messages, use `azimuth-history rebuild /path/to/new/qa.sqlite3`.
