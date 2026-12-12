defmodule OffBroadwayPostgres.Queue do
  @moduledoc false

  # Query builders: validated options in, Ecto queries out. No repo calls
  # and no processes. The caller runs what comes back:
  #
  #     {:update_all, query} -> repo.update_all(query, [])
  #     {:delete_all, query} -> repo.delete_all(query)
  #     :noop                -> nothing to do
  #
  # Field names come from the Ecto schema, so columns with `source:` and
  # reserved words are handled by Ecto, and values are cast to field types.

  import Ecto.Query

  alias OffBroadwayPostgres.Options

  defstruct [
    :schema,
    :prefix,
    :primary_key,
    :order_by,
    :lease_column,
    :lease_secs,
    :pending,
    :filter,
    :on_success,
    :on_failure
  ]

  @type t :: %__MODULE__{}
  @type operation :: {:update_all, Ecto.Query.t()} | {:delete_all, Ecto.Query.t()}

  @doc "Validates `opts` and builds a queue description."
  @spec new(keyword()) :: t()
  def new(opts) do
    opts = Options.validate!(opts)
    schema = opts[:schema]
    primary_key = opts[:primary_key] || default_primary_key(schema)

    queue = %__MODULE__{
      schema: schema,
      prefix: opts[:prefix] || schema.__schema__(:prefix),
      primary_key: primary_key,
      order_by: opts[:order_by] || primary_key,
      lease_column: opts[:lease_column],
      lease_secs: opts[:lease] / 1000,
      pending: opts[:pending] || default_pending(opts[:on_success]),
      filter: opts[:filter],
      on_success: opts[:on_success],
      on_failure: opts[:on_failure]
    }

    validate_fields!(queue)
    queue
  end

  @doc """
  Atomically leases up to `limit` claimable rows and returns them as
  schema structs. Rows are picked in `order_by` order, but RETURNING
  doesn't keep that order, so the result list is unordered.
  """
  @spec claim(t(), pos_integer()) :: operation()
  def claim(%__MODULE__{} = q, limit) do
    pk = q.primary_key

    subset =
      q.schema
      |> select(^[pk])
      |> where(^claimable(q))
      |> order_by(^[asc: q.order_by])
      |> limit(^limit)
      |> lock("FOR UPDATE SKIP LOCKED")
      |> put_prefix(q)

    # Same shape as Oban's fetch_jobs. With the locking SELECT as a plain
    # `IN (subquery)`, the planner may re-run it in a nested loop and lease
    # more than `limit` rows. A materialized CTE is computed exactly once.
    # The fragment keeps Ecto from adding the prefix to the CTE's name.
    query =
      q.schema
      |> with_cte("subset", as: ^subset, materialized: true)
      |> join(:inner, [t], s in fragment(~s("subset")), on: field(t, ^pk) == field(s, ^pk))
      |> select([t], t)
      |> update(^[set: [{q.lease_column, now(:statement)}]])
      |> put_prefix(q)

    {:update_all, query}
  end

  @doc "Operation to run for successfully processed `ids`."
  @spec ack_success(t(), list()) :: operation() | :noop
  def ack_success(q, ids), do: build_ack(q, q.on_success, ids)

  @doc "Operation to run for failed `ids`."
  @spec ack_failure(t(), list()) :: operation() | :noop
  def ack_failure(q, ids), do: build_ack(q, q.on_failure, ids)

  # Broadway calls ack/3 with an empty list all the time; skip the round-trip.
  defp build_ack(_q, _action, []), do: :noop

  # The row keeps its lease until it expires, then gets claimed again.
  # Same recovery path as a crashed consumer.
  defp build_ack(_q, :expire, _ids), do: :noop

  defp build_ack(q, :delete, ids), do: {:delete_all, by_ids(q, ids)}

  defp build_ack(q, {:update, set: set}, ids) do
    # Always release the lease, so a row never looks in-flight forever.
    set = Enum.map(set, fn {field, value} -> {field, value(value)} end)
    set = set ++ [{q.lease_column, nil}]

    {:update_all, q |> by_ids(ids) |> update(^[set: set])}
  end

  defp by_ids(q, ids) do
    pk = q.primary_key

    q.schema
    |> where([t], field(t, ^pk) in ^ids)
    |> put_prefix(q)
  end

  # Every condition a row must meet to be claimed, ANDed together.
  # lease_expired/1 is always present, so the list is never empty.
  defp claimable(q) do
    [q.pending, lease_expired(q), q.filter]
    |> Enum.reject(&is_nil/1)
    |> Enum.reduce(fn condition, acc -> dynamic(^acc and ^condition) end)
  end

  defp lease_expired(%{lease_column: col, lease_secs: secs}) do
    dynamic(
      [t],
      is_nil(field(t, ^col)) or
        field(t, ^col) < fragment("statement_timestamp() - make_interval(secs => ?)", ^secs)
    )
  end

  # statement_timestamp(), not now(), for leases: now() is fixed for the
  # whole transaction, so inside one (e.g. the Ecto test sandbox) a lease
  # would never appear to expire. statement_timestamp() advances per
  # statement. Plain `:now` values in `set:` keep the usual now().
  defp now(:statement), do: dynamic([], fragment("statement_timestamp()"))

  defp value(:now), do: dynamic([], fragment("now()"))
  defp value(value), do: value

  # If success sets one field, a pending row is one where it's still NULL.
  # With several fields we can't know which one means "processed", so the
  # caller has to say.
  defp default_pending({:update, set: [{field, _}]}), do: dynamic([t], is_nil(field(t, ^field)))

  defp default_pending({:update, set: _}) do
    raise ArgumentError, ":pending is required when :on_success sets more than one field"
  end

  # Processed rows are deleted, so every row that's still there is pending.
  defp default_pending(:delete), do: nil

  defp default_primary_key(schema) do
    case schema.__schema__(:primary_key) do
      [pk] ->
        pk

      other ->
        raise ArgumentError,
              "#{inspect(schema)} has primary key #{inspect(other)}; " <>
                "pass :primary_key with a single unique field"
    end
  end

  defp validate_fields!(q) do
    for field <- [q.primary_key, q.order_by, q.lease_column] ++ set_fields(q),
        is_nil(q.schema.__schema__(:type, field)) do
      raise ArgumentError, "#{inspect(q.schema)} has no field #{inspect(field)}"
    end

    :ok
  end

  defp set_fields(q) do
    for {:update, set: set} <- [q.on_success, q.on_failure], {field, _} <- set, do: field
  end

  defp put_prefix(query, %{prefix: nil}), do: query
  defp put_prefix(query, %{prefix: prefix}), do: put_query_prefix(query, prefix)
end
