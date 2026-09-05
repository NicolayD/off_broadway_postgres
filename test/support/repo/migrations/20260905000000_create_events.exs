defmodule OffBroadwayPostgres.TestRepo.Migrations.CreateEvents do
  use Ecto.Migration

  def change do
    create table(:events) do
      add :type, :string
      add :payload, :map
      add :processed_at, :utc_datetime_usec
      add :locked_at, :utc_datetime_usec

      timestamps(type: :utc_datetime_usec, updated_at: false)
    end

    # Mirrors the claim query's predicate: only unprocessed rows are ever scanned.
    create index(:events, [:id], where: "processed_at IS NULL", name: :events_pending_index)
  end
end
