# Dryfork

**Test a database migration against what production is doing *right now* — open
transactions, held locks and all — on a throwaway copy, before it touches the
real thing.**

Built for the virtax Holiday Hackathon (21 December 2026 – 2 January 2027).

---

## The problem

A migration that runs in milliseconds against your test database can take your
app down in production. The migration itself is rarely the problem; what it
*waits behind* is.

Picture a real outage:

1. Somewhere, an app transaction touched the `orders` table and is still open —
   a slow job, a stuck request, a forgotten `BEGIN`.
2. You run `ALTER TABLE orders ADD COLUMN ...`. Adding the column takes
   milliseconds, but it needs the table to itself, so it waits behind that open
   transaction.
3. Every new query on `orders` now queues behind your waiting migration.
4. The whole app freezes — not because the change was slow, but because of what
   was already happening when it ran.

You cannot see this coming by testing the migration on an idle copy. An idle
copy has no open transactions and no locks, so the migration sails through, and
then freezes production the moment you run it for real.

## The idea

A normal database copy — `pg_dump`, a restore, a thin clone — starts Postgres
fresh. Open transactions and their locks are gone, so the copy cannot reproduce
the outage above.

virtax forks a *running machine*: its memory and running processes come across,
not just its disk. So a forked Postgres carries on mid-sentence, with its open
transactions and held locks intact.

Dryfork uses that. It forks production as it actually is, on an isolated network
with no way out, and runs your migration there under a lock timeout. If the
migration would have frozen production, it freezes the fork instead — and
production never feels a thing.

> Your migration works. But right now, against what production is actually
> doing, it would block. Here's proof, on a copy.

## How it works

One run does this:

1. **Snapshot.** Capture a virtax *point* of the running Postgres machine —
   memory, disks and processes at one instant. Production pauses for a fraction
   of a second, then carries on.
2. **Fork.** Copy the point's disk copy-on-write and start a new machine from
   the point, on its own network with outbound traffic blocked from birth. The
   fork wakes up believing it is production, open transactions included.
3. **Test.** Run the migration on the fork with a lock timeout, while watching
   what blocks what.
4. **Judge.** Report `SAFE`, `BLOCKED` or `INCONCLUSIVE`.
5. **Clean up.** Delete the fork, its disk, the point and the network.

The fork is never merged back. Once a migration is shown safe, you run that same
file against production yourself.

## Status

Work in progress. What runs today, and what is next:

- [x] Connect to a virtax cluster from Rust and list machines
- [x] Fork a running Postgres machine (memory + disk), on an isolated network
      with egress blocked
- [x] Delete the fork, its disk, its point and its network
- [x] Verified by hand: an open transaction and its locks survive the fork, and
      a migration run behind that lock times out on the fork while production is
      untouched
- [ ] Run a migration file on the fork and report SAFE / BLOCKED / INCONCLUSIVE
- [ ] Drive realistic query load during the migration and record what gets
      blocked, for how long
- [ ] Fork the same point twice and compare two migration strategies side by side
- [ ] HTML report and run history

## What makes it different

Other virtax entries fork Postgres and keep its warm cache, or run a migration
on a branch and diff the result. Dryfork's focus is narrower and, as far as we
have found, unclaimed: **the collision between a migration and production's live
locks.** It keeps the inherited transactions that other tools close, and reports
the blocking those transactions cause — the thing that actually takes apps down.

## Architecture

```
          your laptop / CI
                │  dryfork <migration.sql>
                ▼
        ┌───────────────┐   virtax Rust SDK
        │   Dryfork     │──────────────┐
        │   (Rust CLI)  │              │
        └───────────────┘              ▼
                                ┌──────────────┐
                                │ virtax (KVM) │
          prod network  ┌───────┴───┐   fork network (egress: none)
                         │  prod PG  │   ┌───────────────┐
                         │ (running) │──▶│  forked PG     │
                         └───────────┘   │ same memory,   │
                                         │ same locks     │
                                         └───────────────┘
```

Secrets (the virtax operator key, the Postgres password) are held in Envi and
injected at run time with `envi run`; they are never written to this repo.

## Security

Dryfork runs other people's SQL by design, so its own safety is part of the
design, not an afterthought:

- **Isolated forks.** Each fork runs on its own virtax network with outbound
  traffic blocked from the moment it starts, so a fork can never reach
  production, send mail, or call out.
- **Migrations run on forks only.** The tool never runs a migration against the
  production machine.
- **No superuser.** Migrations run as a role that owns the tables but is not a
  Postgres superuser, so a hostile migration cannot reach the shell through
  `COPY ... TO PROGRAM`.
- **No shell string building.** User input is passed as arguments, never
  concatenated into a shell command.
- **Short-lived forks.** Each fork has an owner and an expiry and is deleted
  after the test; a cap limits how many run at once.
- **Secrets stay out of Git.** The virtax key and database passwords live in
  Envi, not in this repository or its history.

## Running it

Requires Rust 1.100+, a virtax cluster, and a running machine named `prod`.

    # secrets come from Envi, not from a .env file
    export VIRTAX_API=<your cluster address>
    envi run -- cargo run

Setting up a `prod` machine with sample data, and the full demo, are described in
`docs/` (coming as the tool grows).

## Built during the hackathon

Everything in this repository was written during the virtax Holiday Hackathon. It
builds on the virtax Rust SDK (`virtax` on crates.io) and Tokio, and uses Envi
for secret management. No earlier code was carried in.

## License

MIT
