defmodule OffBroadwayPostgres do
  @moduledoc """
  Off Broadway PostgreSQL Producer.

  ## Telemetry

  OffBroadwayPostgres emits these `:telemetry` events.

  ### `[:off_broadway_postgres, :ack, :start | :stop | :exception]`

  Emitted around each database write made when Broadway acks messages:
  one for the successful messages and one for the failed ones, unless
  there's nothing to write (no messages, or `on_failure: :expire`).

  Measurements:

    * `:system_time` (`:start`) - when the write started
    * `:duration` (`:stop`, `:exception`) - how long it took, in native time units

  Metadata:

    * `:repo` - the `Ecto.Repo` used
    * `:schema` - the `Ecto.Schema` being consumed
    * `:action` - `:success` or `:failure`
    * `:operation` - `:update_all` or `:delete_all`
    * `:count` - number of messages being acked
    * `:rows` (`:stop`) - rows actually updated or deleted. Fewer than
      `:count` means some rows changed or disappeared in the meantime.
    * `:kind`, `:reason`, `:stacktrace` (`:exception`) - the error. A failed
      ack is also logged and doesn't crash the processor; the rows are
      claimed again once their lease expires.
  """

  @typedoc """
  A keyword list of all Broadway options / state
  """
  @type broadway_state :: keyword()
end
