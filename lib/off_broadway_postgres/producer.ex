defmodule OffBroadwayPostgres.Producer do
  @moduledoc """
  TODO
  """
  use GenStage

  @behaviour Broadway.Producer

  alias OffBroadwayPostgres.{Acknowledger, Options, Queue}
  require Logger

  @impl Broadway.Producer
  def prepare_for_start(_module, broadway_opts) do
    {producer_module, opts} = broadway_opts[:producer][:module]

    opts = Options.validate!(opts)
    queue = Queue.new(opts)
    ack_ref = Acknowledger.store(broadway_opts[:name], opts[:repo], queue)

    opts = Keyword.merge(opts, queue: queue, ack_ref: ack_ref)
    {[], put_in(broadway_opts, [:producer, :module], {producer_module, opts})}
  end

  @impl true
  def init(opts) do
    repo = Keyword.fetch!(opts, :repo)
    ensure_repo_started!(repo)

    state = %{
      repo: repo,
      queue: Keyword.fetch!(opts, :queue),
      ack_ref: Keyword.fetch!(opts, :ack_ref),
      batch_size: Keyword.fetch!(opts, :batch_size),
      poll_interval: Keyword.fetch!(opts, :poll_interval),
      demand: 0,
      timer: nil,
      draining: false
    }

    {:producer, state}
  end

  @impl true
  def handle_demand(incoming, state) do
    claim(%{state | demand: state.demand + incoming})
  end

  @impl true
  def prepare_for_draining(state) do
    {:noreply, [], %{cancel_timer(state) | draining: true}}
  end

  @impl true
  def handle_info({:poll, token}, %{timer: {_, token}} = state), do: claim(%{state | timer: nil})

  def handle_info({:poll, _stale_token}, state), do: {:noreply, [], state}

  @impl true
  def terminate(_reason, state) do
    cancel_timer(state)
    :ok
  end

  defp fetch(state, limit) do
    {:update_all, query} = Queue.claim(state.queue, limit)

    meta = %{repo: state.repo, schema: state.queue.schema, limit: limit}

    rows =
      :telemetry.span([:off_broadway_postgres, :claim], meta, fn ->
        {count, rows} = state.repo.update_all(query, [])
        {rows, Map.put(meta, :count, count)}
      end)

    Enum.map(rows, &message(&1, state))
  rescue
    error ->
      log_msg =
        "OffBroadwayPostgres failed to claim #{inspect(state.queue.schema)} rows; " <>
          "retrying in #{state.poll_interval} ms\n" <>
          Exception.format(:error, error, __STACKTRACE__)

      Logger.error(log_msg)

      []
  end

  defp claim(%{draining: true} = state), do: {:noreply, [], state}
  defp claim(%{demand: 0} = state), do: {:noreply, [], state}

  defp claim(state) do
    limit = min(state.demand, state.batch_size)
    messages = fetch(state, limit)
    state = %{state | demand: state.demand - length(messages)}

    {:noreply, messages, schedule_next(state, length(messages) == limit)}
  end

  defp schedule_next(%{demand: 0} = state, _full), do: cancel_timer(state)
  defp schedule_next(state, true), do: schedule(state, 0)
  defp schedule_next(state, false), do: schedule(state, state.poll_interval)

  defp schedule(state, delay) do
    state = cancel_timer(state)
    token = make_ref()
    ref = Process.send_after(self(), {:poll, token}, delay)
    %{state | timer: {ref, token}}
  end

  defp cancel_timer(%{timer: nil} = state), do: state

  defp cancel_timer(%{timer: {ref, _token}} = state) do
    Process.cancel_timer(ref)
    %{state | timer: nil}
  end

  defp message(row, state) do
    %Broadway.Message{
      data: row,
      metadata: %{schema: state.queue.schema},
      acknowledger: {Acknowledger, state.ack_ref, Map.fetch!(row, state.queue.primary_key)}
    }
  end

  defp ensure_repo_started!(repo) do
    if repo not in Ecto.Repo.all_running() do
      raise ArgumentError, """
      Repository #{inspect(repo)} is not started.
      Please ensure your repo is started before starting the Broadway
      producer.
      """
    end
  end
end
