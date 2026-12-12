defmodule OffBroadwayPostgres.Options do
  @moduledoc false

  # Validates and fills in defaults for producer options. Everything
  # downstream (Queue, Producer, Acknowledger) can assume its input passed
  # through here. Checks that need the schema (do these columns exist?)
  # happen in Queue.new/1.

  @dynamic {:or, [{:struct, Ecto.Query.DynamicExpr}, {:in, [nil]}]}

  @definition [
    repo: [
      type: :atom,
      required: true,
      doc: "The `Ecto.Repo` queries run through."
    ],
    schema: [
      type: {:custom, __MODULE__, :validate_schema, []},
      required: true,
      doc: "The `Ecto.Schema` for the table to consume from. Rows are loaded as its structs."
    ],
    prefix: [
      type: {:or, [:string, {:in, [nil]}]},
      default: nil,
      doc: ~s|Postgres schema to query, e.g. `"billing"`. Defaults to the Ecto schema's prefix.|
    ],
    primary_key: [
      type: {:or, [:atom, {:in, [nil]}]},
      default: nil,
      doc: "Primary key field. Defaults to the schema's (single) primary key."
    ],
    order_by: [
      type: {:or, [:atom, {:in, [nil]}]},
      default: nil,
      doc: "Field that decides which pending rows are claimed first. Defaults to the primary key."
    ],
    lease_column: [
      type: :atom,
      default: :locked_at,
      doc: "Nullable timestamp field set when a row is claimed."
    ],
    lease: [
      type: :pos_integer,
      default: :timer.minutes(5),
      doc: "Milliseconds a claimed row stays invisible before it can be claimed again."
    ],
    pending: [
      type: @dynamic,
      default: nil,
      doc:
        "`dynamic/2` matching an unprocessed row, e.g. `dynamic([t], is_nil(t.processed_at))`. " <>
          "Inferred from `:on_success` when nil."
    ],
    filter: [
      type: @dynamic,
      default: nil,
      doc: "Extra `dynamic/2` condition ANDed into the claim query."
    ],
    on_success: [
      type: {:custom, __MODULE__, :validate_action, [:on_success]},
      default: {:update, set: [processed_at: :now]},
      doc: "`{:update, set: [field: value]}` or `:delete`. A value of `:now` means `now()`."
    ],
    on_failure: [
      type: {:custom, __MODULE__, :validate_action, [:on_failure]},
      default: :expire,
      doc: "`:expire` (keep the lease until it runs out), `{:update, set: ...}` or `:delete`."
    ],
    batch_size: [
      type: :pos_integer,
      default: 100,
      doc: "Maximum number of rows claimed by one query."
    ],
    poll_interval: [
      type: :non_neg_integer,
      default: 1_000,
      doc: "Milliseconds to wait before polling again after a short or empty claim."
    ]
  ]

  @doc false
  def definition, do: @definition

  @doc false
  def validate!(opts), do: NimbleOptions.validate!(opts, @definition)

  @doc false
  def validate_schema(schema) when is_atom(schema) do
    if Code.ensure_loaded?(schema) and function_exported?(schema, :__schema__, 1) do
      {:ok, schema}
    else
      {:error, "expected :schema to be an Ecto schema module, got: #{inspect(schema)}"}
    end
  end

  def validate_schema(other) do
    {:error, "expected :schema to be an Ecto schema module, got: #{inspect(other)}"}
  end

  @doc false
  def validate_action(:delete, _which), do: {:ok, :delete}
  def validate_action(:expire, :on_failure), do: {:ok, :expire}

  def validate_action({:update, set: set} = action, _which) when is_list(set) do
    if set != [] and Enum.all?(set, &match?({col, _} when is_atom(col), &1)) do
      {:ok, action}
    else
      {:error, "expected `set:` to be a non-empty keyword list of field => value"}
    end
  end

  def validate_action(other, which) do
    {:error, "invalid #{which} action: #{inspect(other)}"}
  end
end
