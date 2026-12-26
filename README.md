<p align="center"><picture><source media="(prefers-color-scheme: light)" srcset="docs/logo-light.svg"><img src="docs/logo.svg" width="150" alt="Dryfork logo"></picture></p>

# Dryfork

**Test a database migration against what production is doing *right now*, with its
open transactions and held locks, on a throwaway copy before it touches the real
thing.**

Built with Rust on [virtax](https://virtax.dev) for the virtax Holiday Hackathon
(21 December 2026 to 2 January 2027).

## The result in one table

One open transaction was holding a lock on `orders`. Both migrations were tested
from the same snapshot, while normal app queries were running.

| Migration | On a normal `pg_dump` copy | Dryfork | App queries stuck |
|---|---|---|---|
| `ALTER TABLE orders ADD COLUMN phone text` | Passes | **BLOCKED** | 49 of 72 |
| The same change, with the blocker ended first on a second fork | Not tested | **SAFE** | 0 of 60 |
| `CREATE TABLE order_notes (...)` | Not tested | **SAFE** | 0 of 61 |

The test was then repeated 5 times in a row. `bad.sql` was blocked every time, with
37 to 51 app queries stuck, and 0 once the blocker was ended. `good.sql` was safe
every time. [Raw output](docs/five-runs.txt).

See the full report from the first run:
[open it in your browser](https://paranormalrave.github.io/dryfork/sample-report.html)
or [view the file](docs/sample-report.html).

## The problem

A migration that runs in milliseconds on your test database can take your app
down in production. Often the change itself is not slow. The danger is what it
*waits behind*.

1. An app transaction touched the `orders` table and is still open: a slow job, a
   stuck request, a forgotten `BEGIN`.
2. You run `ALTER TABLE orders ADD COLUMN ...`. It needs the table to itself, so
   it waits behind that open transaction.
3. Every new query on `orders` now queues behind your waiting migration.
4. The app freezes, because of what was already happening when you ran it.

An idle copy cannot show you this. A dump or a restore starts Postgres fresh, so
the open transactions and their locks are gone and the migration passes.

## The idea

virtax copies a *running machine*: its memory and running processes, not just its
disk. A forked Postgres carries on with its open transactions and held locks
intact.

Dryfork forks production as it is, runs your migration there under a lock
timeout, and measures how many app queries freeze behind it. If the migration
would have frozen production, it freezes the copy instead.

## How it works

1. **Snapshot.** Capture a virtax *point* of the running Postgres machine: memory,
   disks and processes at one instant.
2. **Fork.** Start a new machine from that point, on its own network with outbound
   traffic blocked.
3. **Load.** Send about 10 normal app queries a second to the fork with `pgbench`.
4. **Migrate.** Run the migration with a 5 second lock timeout. Every half second,
   count the app queries that are stuck.
5. **Judge.** Give a verdict and name the transaction in the way.
6. **Test the fix.** If the migration was blocked, make a second fork from the same
   snapshot, end the blocking transaction there, and run the migration again.
7. **Clean up.** Delete each fork, its disk and its network, then the snapshot.
8. **Report.** Print the results and write `report.html`.

Several migrations can be tested in one run, each on its own fork of the same
snapshot, so the comparison is fair.

| Verdict | Meaning |
|---|---|
| `SAFE` | It finished, and no app query was seen stuck. |
| `SLOW` | It finished, but app queries froze while it ran. |
| `BLOCKED` | It could not get its lock in time. Dryfork names the blocker. |
| `FAILED` | Postgres rejected the SQL. |
| `UNKNOWN` | The app queries never ran, so the test proves nothing. |

The fork is never merged back. You run the migration on production yourself.

## What makes it different

Most database copies start clean, or clear the transactions they inherit.
Dryfork deliberately keeps them. Those inherited locks are the whole point: they
show the collision between a migration and what production is doing.

It also tests the way out. Ending someone's transaction on production is a risk,
so Dryfork tries it on a copy first and shows both results side by side. That
needs a copy with the live transaction still in it, which is what virtax provides.

## Architecture

```
   dryfork <migration.sql> [other.sql]
                |
                |  virtax Rust SDK
                v
        +----------------+
        |  virtax (KVM)  |
        +-------+--------+
                |
      +---------+-----------+
      |                     |
      v                     v
+-----------+  snapshot  +------------------+
| prod      | ---------> | fork             |
| Postgres  |            | same memory      |
| (running) |            | same locks       |
+-----------+            | no network out   |
                         +------------------+
```

## Running it

You need Rust 1.100 or newer, a virtax cluster, and a running machine named
`prod` with Postgres and `pgbench` installed.

**1. Tell Dryfork how to reach virtax**

```
export VIRTAX_API=<your cluster address>
export VIRTAX_API_KEY=<your key>
```

Or keep both in [Envi](https://envisecrets.com) and let it hand them over at run
time. `envi.toml` holds only project IDs. Use your own project with `envi init`.

    envi run -- cargo run -- examples/bad.sql examples/good.sql

**2. Create the sample table on `prod`**

```sql
CREATE TABLE orders (id int PRIMARY KEY, status text);
INSERT INTO orders VALUES (1, 'new');
```

**3. Hold a lock on it, like a forgotten transaction would**

Leave this open in a separate `psql` session on `prod`:

```sql
BEGIN;
UPDATE orders SET status = 'paid' WHERE id = 1;
```

**4. Test both migrations**

```
cargo run -- examples/bad.sql examples/good.sql
```

Then open `report.html`. To test your own app, put one of its real queries in
`load.sql`.

Run the tests with `cargo test`. They do not need virtax or a database.

## Project structure

```
dryfork/
  src/
    main.rs
    fork.rs
    verdict.rs
    report.rs
    report.html
  examples/
    bad.sql
    good.sql
  docs/
    index.html
    logo.svg
    logo-light.svg
    sample-report.html
    five-runs.txt
  load.sql
  envi.toml
  Cargo.toml
  Cargo.lock
```

| File | What it does |
|---|---|
| `src/main.rs` | Runs the whole test: snapshots production, tests each migration on its own fork, measures the stuck queries, tests the fix, and prints the results. |
| `src/fork.rs` | Creates and destroys a fork. Each fork owns its virtax machine and network. |
| `src/verdict.rs` | Decides the verdict from what was measured. |
| `src/report.rs` | Turns the results into data and writes `report.html`. |
| `src/report.html` | The report page design. It is built into the program when it compiles. |
| `examples/bad.sql` | Adds a column to `orders`. Blocked while another transaction is using the table. |
| `examples/good.sql` | Creates a new table, so it does not wait for `orders`. |
| `docs/logo.svg`, `docs/logo-light.svg` | The Dryfork logo, for dark and light pages. |
| `docs/index.html` | Opens the sample report from the project page. |
| `docs/sample-report.html` | A real report from the run shown above. |
| `docs/five-runs.txt` | The raw output of five runs in a row. |
| `load.sql` | The normal app query sent while a migration runs. |
| `envi.toml` | Links this folder to an Envi project. Holds IDs, not secrets. |
| `Cargo.toml`, `Cargo.lock` | The Rust dependencies and their exact versions. |

## How forks are managed

Each fork is a Rust value that owns its virtax machine and network.

- **Isolation comes from virtax.** Every fork is its own VM, with no outbound
  network access.
- **Cleanup comes from ownership.** `destroy(self)` takes the fork, so using it
  after deletion is a compile error.
- **Failed tests clean up too.** The fork is destroyed before any test error is
  returned.
- **So does Ctrl+C.** The first press stops the test and deletes the fork and the
  snapshot. A second press quits at once.

## Security

- **Migrations run on forks only.** On production, Dryfork takes the snapshot and
  runs one read-only query for the database size and time.
- **No network out.** Each fork starts with outbound traffic blocked.
- **Its own password.** Dryfork changes the fork's `postgres` password before the
  migration runs.
- **No shell strings.** Commands are passed as argument lists.
- **No keys in Git.** The virtax key is read from the environment, or handed over by
  Envi.

## Known limitations

- A verdict describes the moment of the snapshot. New transactions can change it.
- A fork holds a full copy of production's data while the test runs.
- Migrations run as the `postgres` superuser.
- App queries are sampled every half second, so a very short freeze can be missed.
- The app traffic is one repeated query, not a recording of real traffic.
- A crash, or pressing Ctrl+C twice, can leave a fork or snapshot behind.
- Testing the fix ends one blocker. If several transactions are in the way, the
  second test can still be blocked, and the report says so.

## Next

- Run migrations as a non-superuser role.
- Replay recorded app traffic instead of one repeated query.

## Built during the hackathon

Everything in this repository was written during the virtax Holiday Hackathon. It
builds on the virtax Rust SDK, Tokio and serde_json. No earlier code was carried
in.

## License

MIT
