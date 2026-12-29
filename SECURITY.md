# Security

Please report vulnerabilities through GitHub's private reporting (Security tab,
"Report a vulnerability") rather than a public issue.

What the tool touches:

- `capture` sends only AUTH, SELECT, INFO, CONFIG GET, CLIENT ID, CLIENT LIST,
  MEMORY STATS, MEMORY USAGE, PTTL and MONITOR.
- MONITOR shows it every command, values included. Values are measured and
  discarded. Key names are stored as unsalted 64-bit hashes, so someone who has a
  trace and can guess a key name can check whether it was used. Traces are
  created readable by their owner only.
- Pass credentials in `REDIS_URL` rather than `-url`, so that they do not show up
  in the process list.
- `validate` starts its own redis-server on a unix socket in a private temporary
  directory. It never connects to yours.
