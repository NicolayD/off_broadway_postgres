defmodule OffBroadwayPostgres.Producer do
  @moduledoc """
  A GenStage producer that continuously fetches records from PostgreSQL
  based on the configured strategy.

  This producer is designed to work with Ecto repositories, making it easy
  to integrate with existing Elixir applications.

  ## Strategies

  - `OffBroadwayPostgres.TimestampStrategy` - Fetch records based on a timestamp column
  - `OffBroadwayPostgres.SequentialIdStrategy` - Fetch records based on an auto-incrementing ID
  - `OffBroadwayPostgres.NotificationStrategy` - Use PostgreSQL LISTEN/NOTIFY for real-time updates

  ## Options

  - `:repo` - Required. The Ecto repository module to use for queries.
  - `:schema` - Required. The Ecto schema module representing the table.
  - `:query` - Optional. A custom Ecto query to use as the base query.
  - `:strategy` - Required unless `:strategy_module` is provided. One of:
      - `:timestamp` - Track records by timestamp column
      - `:sequential_id` - Track records by auto-incrementing ID
      - `:notification` - Use LISTEN/NOTIFY for real-time updates
  - `:strategy_module` - Optional. A custom module that implements
    `OffBroadwayPostgres.Strategy`.
  - `:strategy_opts` - Optional. Options specific to the chosen strategy:
      - For `:timestamp`: `:column` (required), `:initial_value` (optional)
      - For `:sequential_id`: `:column` (required), `:initial_value` (optional)
      - For `:notification`: `:channel` (required)
  - `:batch_size` - Optional. Number of records to fetch per query (default: 100).
  - `:poll_interval` - Optional. Milliseconds between polls (default: 1000).

  ## Example

  ```elixir
  defmodule MyApp.EventConsumer do
    use Broadway

    def start_link(_opts) do
      Broadway.start_link(__MODULE__,
        name: __MODULE__,
        producer: [
          module: {
            OffBroadwayPostgres.Producer,
            [
              repo: MyApp.Repo,
              schema: MyApp.Event,
              strategy: :timestamp,
              strategy_opts: [
                column: :inserted_at,
                initial_value: ~U[2024-01-01 00:00:00Z]
              ],
              batch_size: 500,
              poll_interval: 5000
            ]
          },
          transformer: {__MODULE__, :transform, []},
          concurrency: 1
        ],
        processors: [
          default: [concurrency: 10]
        ]
      )
    end

    @impl true
    def handle_message(_, message, _) do
      event = message.data
      # Process your event here
      IO.inspect(event, label: "Processing event")
      message
    end

    def transform(event, _opts) do
      %Broadway.Message{
        data: event,
        acknowledger: {Broadway.NoopAcknowledger, nil, nil}
      }
    end
  end
  ```

  ## Using with Custom Queries

  You can provide a custom Ecto query as the base:

  ```elixir
  import Ecto.Query

  base_query =
    from e in MyApp.Event,
    where: e.status == "pending",
    preload: [:user, :metadata]

  Broadway.start_link(MyApp.EventConsumer,
    producer: [
      module: {
        OffBroadwayPostgres.Producer,
        [
          repo: MyApp.Repo,
          schema: MyApp.Event,
          query: base_query,
          strategy: :timestamp,
          strategy_opts: [column: :inserted_at]
        ]
      }
    ]
  )
  ```
  """
  use GenStage
  require Logger

  alias OffBroadwayPostgres.{TimestampStrategy, SequentialIdStrategy, NotificationStrategy}

  @strategies %{
    timestamp: TimestampStrategy,
    sequential_id: SequentialIdStrategy,
    notification: NotificationStrategy
  }

  @default_batch_size 100
  @default_poll_interval 1000

  @doc """
  Starts the PostgreSQL producer.
  """
  def start_link(opts) do
    GenStage.start_link(__MODULE__, opts)
  end

  @impl true
  def init(opts) do
    # Validate required options
    validate_opts!(opts)

    # Get the strategy module
    strategy_mod =
      case Keyword.get(opts, :strategy_module) do
        nil ->
          strategy = Keyword.fetch!(opts, :strategy)

          Map.get(@strategies, strategy) ||
            raise ArgumentError, "Unknown strategy: #{inspect(strategy)}"

        mod ->
          mod
      end

    # Build initial state
    state = %{
      repo: Keyword.fetch!(opts, :repo),
      schema: Keyword.fetch!(opts, :schema),
      query: Keyword.get(opts, :query),
      strategy_module: strategy_mod,
      strategy_opts: Keyword.get(opts, :strategy_opts, []),
      batch_size: Keyword.get(opts, :batch_size, @default_batch_size),
      poll_interval: Keyword.get(opts, :poll_interval, @default_poll_interval),
      demand: 0,
      timer: nil
    }

    # Ensure repo is started
    ensure_repo_started!(state.repo)

    # Initialize strategy
    state =
      if function_exported?(strategy_mod, :init, 1) do
        strategy_mod.init(state)
      else
        state
      end

    # Start polling timer if not using notification strategy
    state = maybe_start_timer(state)

    {:producer, state}
  end

  @impl true
  def handle_demand(demand, state) when demand > 0 do
    # Add demand to state
    state = %{state | demand: state.demand + demand}

    # Try to fulfill demand immediately
    {state, messages} = fetch_messages(state)

    {:noreply, messages, state}
  end

  def handle_demand(_demand, state) do
    {:noreply, [], state}
  end

  @impl true
  def handle_info(:poll, state) do
    # Only fetch if there's demand
    {state, messages} =
      if state.demand > 0 do
        fetch_messages(state)
      else
        {state, []}
      end

    # Restart timer
    state = maybe_start_timer(state)

    {:noreply, messages, state}
  end

  # Handle PostgreSQL notifications
  def handle_info({:notification, _pid, _ref, channel, payload}, state) do
    mod = state.strategy_module

    {state, messages} =
      if function_exported?(mod, :handle_notification, 3) do
        mod.handle_notification(state, channel, payload)
      else
        {state, []}
      end

    {:noreply, messages, state}
  end

  def handle_info(msg, state) do
    Logger.debug("Unhandled message: #{inspect(msg)}")
    {:noreply, [], state}
  end

  @impl true
  def terminate(_reason, state) do
    # Cancel timer if exists
    if state.timer do
      Process.cancel_timer(state.timer)
    end

    # Let strategy clean up
    mod = state.strategy_module

    if function_exported?(mod, :terminate, 1) do
      mod.terminate(state)
    end

    :ok
  end

  # Private functions

  defp validate_opts!(opts) do
    unless Keyword.has_key?(opts, :repo) do
      raise ArgumentError, ":repo option is required"
    end

    unless Keyword.has_key?(opts, :schema) or Keyword.has_key?(opts, :query) do
      raise ArgumentError, "either :schema or :query option is required"
    end

    unless Keyword.has_key?(opts, :strategy) or Keyword.has_key?(opts, :strategy_module) do
      raise ArgumentError, "either :strategy or :strategy_module option is required"
    end
  end

  defp ensure_repo_started!(repo) do
    if repo not in Ecto.Repo.all_running() do
      raise ArgumentError, """
      Repository #{inspect(repo)} is not started.
      Please ensure your repo is started before starting the Broadway producer.
      """
    end

    :ok
  end

  defp maybe_start_timer(state) do
    # Don't use timer for notification strategy
    if state.strategy_module == NotificationStrategy do
      state
    else
      timer = Process.send_after(self(), :poll, state.poll_interval)
      %{state | timer: timer}
    end
  end

  defp fetch_messages(state) do
    mod = state.strategy_module

    # Let strategy prepare the state
    state =
      if function_exported?(mod, :before_execute, 1) do
        mod.before_execute(state)
      else
        state
      end

    # Execute the query
    {state, records} = mod.execute(state)

    # Transform records to Broadway messages
    messages = Enum.map(records, &build_message(&1, state))

    # Update demand
    state = %{state | demand: max(0, state.demand - length(messages))}

    # Let strategy do post-processing
    state =
      if function_exported?(mod, :after_execute, 2) do
        mod.after_execute(state, records)
      else
        state
      end

    {state, messages}
  end

  defp build_message(record, state) do
    %Broadway.Message{
      data: record,
      acknowledger: {Broadway.NoopAcknowledger, nil, nil},
      metadata: %{
        schema: state.schema,
        timestamp: DateTime.utc_now()
      }
    }
  end
end
