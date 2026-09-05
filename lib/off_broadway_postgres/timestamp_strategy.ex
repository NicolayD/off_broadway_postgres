defmodule OffBroadwayPostgres.TimestampStrategy do
  @moduledoc """
  A strategy that fetches records based on a timestamp column.

  This strategy keeps track of the last seen timestamp and fetches
  all records with a timestamp greater than that value.

  ## Options

  - `:column` - Required. The name of the timestamp column to track (as an atom).
  - `:initial_value` - Optional. The initial timestamp to start from.
    If not provided, starts from the current time.
  - `:order` - Optional. The order direction, either `:asc` or `:desc`.
    Defaults to `:asc`.
  """

  @behaviour OffBroadwayPostgres.Strategy

  import Ecto.Query

  @impl true
  def init(state) do
    opts = state.strategy_opts

    column = Keyword.fetch!(opts, :column)
    initial_value = Keyword.get(opts, :initial_value, DateTime.utc_now())
    order = Keyword.get(opts, :order, :asc)

    Map.merge(state, %{
      timestamp_column: column,
      last_timestamp: initial_value,
      order: order
    })
  end

  @impl true
  def execute(state) do
    query = build_query(state)

    # Execute query using Ecto
    records = state.repo.all(query)

    # Update last timestamp if we got results
    state =
      case records do
        [] ->
          state

        _ ->
          last_record = if state.order == :asc, do: List.last(records), else: List.first(records)
          timestamp = Map.get(last_record, state.timestamp_column)
          %{state | last_timestamp: timestamp}
      end

    {state, records}
  end

  defp build_query(state) do
    base_query = state.query || from(s in state.schema)

    from(q in base_query,
      where: ^cursor_condition(state.timestamp_column, state.last_timestamp, state.order),
      order_by: [{^state.order, field(q, ^state.timestamp_column)}],
      limit: ^state.batch_size
    )
  end

  defp cursor_condition(column, value, :asc), do: dynamic([q], field(q, ^column) > ^value)
  defp cursor_condition(column, value, :desc), do: dynamic([q], field(q, ^column) < ^value)
end
