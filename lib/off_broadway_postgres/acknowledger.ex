defmodule OffBroadwayPostgres.Acknowledger do
  @moduledoc false

  # Broadway calls ack/3 in the processor or batcher process, never in the
  # producer. In lease mode an ack is just a database write: if it fails,
  # the lease expires and the row is claimed again, so errors are reported
  # (telemetry + log) and swallowed instead of crashing the processor.
  #
  # The repo and Queue live in :persistent_term under a small key, so each
  # message only carries that key. Like BroadwaySQS, the config is stored
  # once per pipeline and never erased: a restart stores an equal value,
  # which :persistent_term treats as a no-op, and erasing it could break
  # acks still in flight after a producer crash.

  @behaviour Broadway.Acknowledger

  require Logger

  alias OffBroadwayPostgres.Queue

  @doc false
  @spec store(term(), module(), Queue.t()) :: term()
  def store(broadway_name, repo, %Queue{} = queue) do
    key = {OffBroadwayPostgres, broadway_name}
    :persistent_term.put(key, %{repo: repo, queue: queue})
    key
  end

  @impl true
  def ack(key, successful, failed) do
    %{repo: repo, queue: queue} = :persistent_term.get(key)

    run(repo, queue, :success, ids(successful))
    run(repo, queue, :failure, ids(failed))
    :ok
  end

  defp ids(messages), do: Enum.map(messages, fn %{acknowledger: {_, _, id}} -> id end)

  defp run(repo, queue, action, ids) do
    case build(queue, action, ids) do
      :noop -> :ok
      {operation, query} -> execute(repo, queue, action, length(ids), operation, query)
    end
  end

  defp build(queue, :success, ids), do: Queue.ack_success(queue, ids)
  defp build(queue, :failure, ids), do: Queue.ack_failure(queue, ids)

  # The rescue is outside the span on purpose: span/3 emits :exception and
  # re-raises, then we log and carry on.
  defp execute(repo, queue, action, count, operation, query) do
    meta = %{
      repo: repo,
      schema: queue.schema,
      action: action,
      operation: operation,
      count: count
    }

    :telemetry.span([:off_broadway_postgres, :ack], meta, fn ->
      {rows, _} = query!(repo, operation, query)
      {:ok, Map.put(meta, :rows, rows)}
    end)
  rescue
    exception ->
      Logger.error(
        "OffBroadwayPostgres failed to ack #{count} #{inspect(queue.schema)} row(s) " <>
          "(#{action}); they'll be retried when their lease expires\n" <>
          Exception.format(:error, exception, __STACKTRACE__)
      )

      :ok
  end

  defp query!(repo, :update_all, query), do: repo.update_all(query, [])
  defp query!(repo, :delete_all, query), do: repo.delete_all(query)
end
