defmodule OffBroadwayPostgres.MixProject do
  use Mix.Project

  @version "0.1.0"
  @description "A PostgreSQL connector for Broadway"
  @repo_url "https://github.com/nicolayd/off_broadway_postgres"

  def project do
    [
      app: :off_broadway_postgres,
      version: @version,
      description: @description,
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      aliases: aliases(),
      deps: deps(),
      docs: docs(),
      # package: package(),
      source_url: @repo_url
    ]
  end

  def cli do
    [
      preferred_envs: [
        "test.setup": :test,
        "test.reset": :test
      ]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      extra_applications: [:logger]
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      {:broadway, "~> 1.2.1"},
      {:nimble_options, "~> 1.1"},
      {:telemetry, "~> 1.0"},
      {:ex_doc, "~> 0.34", only: [:dev, :docs], runtime: false},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:ecto, "~> 3.12"},
      {:postgrex, "~> 0.17"},
      {:jason, "~> 1.4"},
      {:ecto_sql, "~> 3.10", optional: true},
      {:dialyxir, "~> 1.3", only: [:dev], runtime: false}
    ]
  end

  defp aliases do
    [
      "test.setup": ["ecto.create --quiet", "ecto.migrate --quiet"],
      "test.reset": ["ecto.drop --quiet", "test.setup"]
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md"],
      source_url: "https://github.com/nicolayd/off_broadway_postgres"
    ]
  end
end
