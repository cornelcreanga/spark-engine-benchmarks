# SELECT workloads

`queries.json` is the versioned query registry. Each entry has an ID, name and SQL
text containing named template parameters. `scripts/benchmarks/run-select.py`
resolves those parameters against the actual OCSF schema and writes executable
`Qxx-map.sql` and `Qxx-variant.sql` files into the result directory.

Q09 and Q10 use keys selected from the current Variant files' Parquet footers;
never hard-code a key as shredded based only on the writer setting. The matching
map query uses the same key, value and event-type scope. Literal dotted keys use
quoted Variant paths such as `$['metadata.extensions']`, not nested paths such as
`$.metadata.extensions`.

`regex-rules.json` defines 25 independent benchmark rules, each with an inert
positive string and a benign negative string. The runner validates those fixtures
with Spark SQL outside timing. Q12 uses the first rule; Q13 evaluates all 25 as
independent conditional aggregates. Commands are data only and never executed.
The rules are not a production detection catalogue. Queries scan both a process's
own command line and, when that is absent, its actor process's command line.

See [the Minikube guide](../../docs/minikube.md) for execution, table lifetime,
reader limitations, output consumption and interpretation of the measurements.
