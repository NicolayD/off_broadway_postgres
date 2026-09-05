import Config

# Only this project's own test suite reads these. Mix never loads a
# dependency's config, so nothing here reaches apps using this library.

config :logger, level: :warning

config :off_broadway_postgres, ecto_repos: [OffBroadwayPostgres.TestRepo]

config :off_broadway_postgres, OffBroadwayPostgres.TestRepo,
  username: System.get_env("PGUSER") || System.get_env("USER"),
  password: System.get_env("PGPASSWORD") || "",
  hostname: System.get_env("PGHOST") || "localhost",
  port: String.to_integer(System.get_env("PGPORT") || "5432"),
  database: System.get_env("PGDATABASE") || "off_broadway_postgres_test",
  pool: Ecto.Adapters.SQL.Sandbox,
  pool_size: 10,
  # Keep test migrations out of priv/, which *is* shipped in the hex package.
  priv: "test/support/repo"
