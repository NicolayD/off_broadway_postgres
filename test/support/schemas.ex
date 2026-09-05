defmodule OffBroadwayPostgres.TestSchemas do
  @moduledoc false

  defmodule Event do
    @moduledoc false
    use Ecto.Schema

    schema "events" do
      field :type, :string
      field :payload, :map
      field :processed_at, :utc_datetime_usec
      field :locked_at, :utc_datetime_usec

      timestamps(type: :utc_datetime_usec, updated_at: false)
    end
  end
end
