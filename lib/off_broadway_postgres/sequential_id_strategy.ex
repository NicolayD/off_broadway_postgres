defmodule OffBroadwayPostgres.SequentialIdStrategy do
  @moduledoc """
  A strategy that fetches records based on a sequential ID column.

  This strategy keeps track of the last seen ID and fetches
  all records with an ID greater than that value.

  ## Options

  - `:column` - Required. The name of the ID column to track (as an atom).
  - `:initial_value` - Optional. The initial ID to start from (default: 0).
  - `:order` - Optional. The order direction, either `:asc` or `:desc`.
    Defaults to `:asc`.
  """

  @behaviour OffBroadwayPostgres.Strategy

  import Ecto.Query

  @impl true
  def init(state) do
    opts = state.strategy_opts

    column = Keyword.fetch!(opts, :column)
    initial_value = Keyword.get(opts, :initial_value, 0)
    order = Keyword.get(opts, :order, :asc)

    Map.merge(state, %{
      id_column: column,
      last_id: initial_value,
      order: order
    })
  end

  @impl true
  def execute(state) do
    query = build_query(state)

    # Execute query using Ecto
    records = state.repo.all(query)

    # Update last ID if we got results
    state =
      case records do
        [] ->
          state

        _ ->
          last_record = if state.order == :asc, do: List.last(records), else: List.first(records)
          last_id = Map.get(last_record, state.id_column)
          %{state | last_id: last_id}
      end

    {state, records}
  end

  defp build_query(state) do
    base_query = state.query || from(s in state.schema)

    from(q in base_query,
      where: field(q, ^state.id_column) > ^state.last_id,
      order_by: [{^state.order, field(q, ^state.id_column)}],
      limit: ^state.batch_size
    )
  end
end
