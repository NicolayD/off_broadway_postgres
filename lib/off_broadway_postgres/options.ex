defmodule OffBroadwayPostgres.Options do
  @moduledoc false

  # Validates and fills in defaults for producer options. Everything
  # downstream (Queue, Producer, Acknowledger) can assume its input passed
  # through here.

  @definition [
    repo: [
      type: :atom,
      required: true,
      doc: "The `Ecto.Repo` queries run through."
    ],
    table: [
      type: :string,
      required: true,
      doc: ~s|Table to consume from, unquoted, e.g. `"events"`.|
    ],
    prefix: [
      type: {:or, [:string, {:in, [nil]}]},
      default: nil,
      doc: ~s|Optional schema qualifier, e.g. `"public"`.|
    ],
    primary_key: [
      type: :atom,
      default: :id,
      doc: "Primary key column. Used to claim and ack rows."
    ],
    order_by: [
      type: :atom,
      default: :id,
      doc: "Column that decides which pending rows are claimed first."
    ],
    lease_column: [
      type: :atom,
      default: :locked_at,
      doc: "Nullable timestamp column set when a row is claimed."
    ],
    lease: [
      type: :pos_integer,
      default: :timer.minutes(5),
      doc: "Milliseconds a claimed row stays invisible before it can be claimed again."
    ],
    pending: [
      type: {:or, [:string, {:in, [nil]}]},
      default: nil,
      doc: "SQL predicate for an unprocessed row. Inferred from `:on_success` when nil."
    ],
    filter: [
      type: {:or, [:string, {:in, [nil]}]},
      default: nil,
      doc: "Extra SQL predicate ANDed into the claim query. Trusted developer input."
    ],
    schema: [
      type: {:or, [:atom, {:in, [nil]}]},
      default: nil,
      doc: "Optional `Ecto.Schema` to load rows into. Rows are plain maps when nil."
    ],
    on_success: [
      type: {:custom, __MODULE__, :validate_action, [:on_success]},
      default: {:update, set: [processed_at: {:fragment, "now()"}]},
      doc: "`{:update, set: [column: value]}` or `:delete`."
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
  def validate_action(:delete, _which), do: {:ok, :delete}
  def validate_action(:expire, :on_failure), do: {:ok, :expire}

  def validate_action({:update, set: set} = action, _which) when is_list(set) do
    if set != [] and Enum.all?(set, &match?({col, _} when is_atom(col), &1)) do
      {:ok, action}
    else
      {:error, "expected `set:` to be a non-empty keyword list of column => value"}
    end
  end

  def validate_action(other, which) do
    {:error, "invalid #{which} action: #{inspect(other)}"}
  end
end
