# OffBroadwayPostgres

[![CI](https://github.com/NicolayD/off_broadway_postgres/actions/workflows/ci.yml/badge.svg)](https://github.com/NicolayD/off_broadway_postgres/actions/workflows/ci.yml)

A PostgreSQL connector for [Broadway](https://github.com/dashbitco/broadway).

> **Status:** early development. Hobby project. The API is not stable yet.

## Why

Most Broadway connectors assume the work arrives on a queue - SQS, Kafka, RabbitMQ. But plenty of background work starts from data you already have: rows in a table you already own.

Take a table of messages or emails sent - not all providers return cost data or other metadata with webhooks, sometimes you have to make an additional HTTP request for each individual record to get more details on it. This can be helpful for internal analytics in many cases.

The same case can turn up in other industries, too. A `shipments` table needs the carrier's tracking state and its billed weight, for example.

That, in a way, is a pipeline. Read the rows that haven't been processed yet, call an API, write the result back, mark the row done. It wants concurrency, batching, rate limiting, retries and backpressure, all of which Broadway already gives us. The missing piece is a producer that reads from the table you already have.

The goal of `OffBroadwayPostgres` is to be that producer. Point it at an existing table and it hands you rows as Broadway messages, marking them processed once your pipeline acknowledges them. There is no separate queue to operate, and nothing changes about how the records get written in the first place. And you will also be able to set how far back to scan - in many cases, you might want to process the data for the previous day, or hour. Some of the data you're looking for might not be available yet if you process the records immediately after they're created or updated, but still this would be possible with `OffBroadwayPostgres`.

If you would rather not touch the original table, the same mechanism works against a dedicated table that you insert into and delete from as records are processed, but this starts to look more like Oban.

## Why not Oban?

[Oban](https://github.com/oban-bg/oban) is an amazing library and is certainly one of the most useful Elixir libraries out there. However, in some cases it can be too complex in my view - it involves various new Postgres schemas, allows for so many features like workflows, scheduling, etc., but also you need to know at write time that something needs to run so that you enqueue it.

Additionally, I just wanted to use building this library as a learning experience - both in terms of the Elixir ecosystem but also in open source. I will do my best to make it useful, although I realize it might have very little utility to many people that already use other tools.

Nevertheless, here are my more practical reasons I decided to still work on this project. 

The biggest one is that this library targets the case where the work is implied by rows that already exist.

- **No change to the write path is needed** Enqueuing a job per record means touching the code that writes those records - or adding a trigger, or running a backfill script. Here the table that already exists *is* the queue. That makes it easily pluggable in existing applications, but it can also help when rows arrive from outside the application: an integration, a bulk `COPY`, a replication stream, etc.
- **No second copy of the data** A job per record means one new database row (or message in other services) for every row that is already stored. The goal here is to avoid this.
- **Backfills** Processing existing rows would be straightforward and not require new jobs or branching in implementation logic between live syncing and backfilling (ideally, I haven't got to that part yet, there's a big chance I'm underestimating it).

Batching is a smaller difference than it first appears: Oban Pro's chunk workers will hand a worker many jobs at once. But those are still individual job rows, created and retained per record.

As already mentioned, Oban does a great deal that this library would not - retries with backoff, uniqueness, cron, a web interface, and many, many more features. It is natural to reach for it in most practical cases and I assume almost every big Elixir product already uses it anyway, so I'd still recommend it in many, many cases.

## Installation

If [available in Hex](https://hex.pm/docs/publish), the package can be installed
by adding `off_broadway_postgres` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:off_broadway_postgres, "~> 0.1.0"}
  ]
end
```
