# Lakeleto examples

A tiny CSV to try the first-run loop against. It deliberately has nulls (`score`,
`active`) so `profile` shows non-trivial null counts.

```bash
# from the repo root
cargo run --bin lakeleto -- schema  ./examples/people.csv
cargo run --bin lakeleto -- head    ./examples/people.csv -n 5
cargo run --bin lakeleto -- profile ./examples/people.csv
cargo run --bin lakeleto -- info    ./examples/people.csv
cargo run --bin lakeleto -- engines

# machine-readable output for piping
cargo run --bin lakeleto -- head ./examples/people.csv -o json
```

SQL (opt-in, needs the `sql` feature):

```bash
cargo run --features sql --bin lakeleto -- \
  query "SELECT city, count(*) AS n, avg(score) AS avg_score FROM t GROUP BY city ORDER BY n DESC" \
  --file ./examples/people.csv
```

To try Parquet, write one from this CSV with the `sql` feature (DuckDB/pandas also work):

```bash
cargo run --features sql --bin lakeleto -- \
  query "COPY (SELECT * FROM t) TO 'people.parquet'" --file .../people.csv  # (blocked: read-only guard)
```

> Note: `lakeleto query` is read-only by design, so it won't write Parquet. Use DuckDB
> (`duckdb -c "COPY (SELECT * FROM 'people.csv') TO 'people.parquet'"`) or pandas to
> produce a Parquet fixture, then `lakeleto schema people.parquet`.

## Agents behind MCPdef

[`mcpdef/lakeleto.toml`](mcpdef/lakeleto.toml) puts
[MCPdef](https://github.com/lucheeseng827/mcpdef), an MCP gateway, in front of `lakeleto serve`'s
`POST /v1/mcp`. It holds Lakeleto's token, gives each agent a key of its own, serves only the read
tools, and records each call. The comments in the file have the steps.
[`mcpdef/check.sh`](mcpdef/check.sh) runs the two together and checks what an agent gets:
`bash ./examples/mcpdef/check.sh <mcpdef> <lakeleto>`.

## A mart refreshed by dagron

[`dagron/orders_mart.yaml`](dagron/orders_mart.yaml) is a dagron workflow of three `lakeleto`
commands: `check --max-age` on the landing data, `create-table --version` to refresh a mart, and
`observe` to send the mart's `@latest` to a doneyet Pulse monitor. Its refresh task declares
`produces:` with the URI Lakeleto gives the mart, so `lakeleto lineage <mart>@latest
--lineage-from dagron:<url>` finds the workflow's runs. `observe` and `lineage` need a build with
`--features observe,openlineage`, which the release binaries have from 0.7.0; the comments in the file say why each step is as it is.
`observe` sends with `DONEYET_ADMIN_TOKEN`; the `lineage` lookup asks dagron with
`LAKELETO_LINEAGE_TOKEN` (when dagron wants one), not with doneyet's token.
