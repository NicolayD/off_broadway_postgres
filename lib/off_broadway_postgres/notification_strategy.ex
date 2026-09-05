defmodule OffBroadwayPostgres.NotificationStrategy do
  @moduledoc """
  A strategy that uses PostgreSQL LISTEN/NOTIFY for real-time updates.

  This strategy listens to a PostgreSQL notification channel and
  fetches records when notifications are received.

  ## Options

  - `:channel` - Required. The notification channel to listen to.
  - `:id_field` - Optional. The field in the payload containing the record ID (default: "id").

  ## Database Setup

  You'll need to set up triggers in your database to send notifications:

  ```sql
  CREATE OR REPLACE FUNCTION notify_record_inserted()
  RETURNS TRIGGER AS $$
  BEGIN
    PERFORM pg_notify('your_channel', json_build_object(
      'action', TG_OP,
      'id', NEW.id,
      'table', TG_TABLE_NAME
    )::text);
    RETURN NEW;
  END;
  $$ LANGUAGE plpgsql;

  CREATE TRIGGER your_table_notify
    AFTER INSERT OR UPDATE ON your_table
    FOR EACH ROW
    EXECUTE FUNCTION notify_record_inserted();
  ```
  """

  @behaviour OffBroadwayPostgres.Strategy

  import Ecto.Query
  require Logger

  @impl true
  def init(state) do
    opts = state.strategy_opts
    channel = Keyword.fetch!(opts, :channel)
    id_field = Keyword.get(opts, :id_field, "id")

    # Start listening to the channel
    config = state.repo.config()
    {:ok, pid} = Postgrex.Notifications.start_link(config)
    {:ok, ref} = Postgrex.Notifications.listen(pid, channel)

    Map.merge(state, %{
      notification_channel: channel,
      notification_pid: pid,
      notification_ref: ref,
      id_field: id_field,
      pending_ids: []
    })
  end

  @impl true
  def execute(state) do
    # Fetch any pending records
    if state.pending_ids == [] do
      {state, []}
    else
      ids = Enum.take(state.pending_ids, state.batch_size)
      remaining_ids = Enum.drop(state.pending_ids, state.batch_size)

      query = build_query(state, ids)
      records = state.repo.all(query)

      state = %{state | pending_ids: remaining_ids}
      {state, records}
    end
  end

  @impl true
  def handle_notification(state, _channel, payload) do
    # Parse the notification payload
    case Jason.decode(payload) do
      {:ok, %{"id" => id}} ->
        # Add ID to pending list
        state = %{state | pending_ids: state.pending_ids ++ [id]}

        # Immediately fetch if we have demand
        if state.demand > 0 do
          execute(state)
        else
          {state, []}
        end

      {:error, error} ->
        Logger.error("Failed to parse notification payload: #{inspect(error)}")
        {state, []}
    end
  end

  @impl true
  def terminate(state) do
    if state[:notification_pid] do
      Postgrex.Notifications.unlisten(state.notification_pid, state.notification_ref)
      GenServer.stop(state.notification_pid)
    end

    :ok
  end

  defp build_query(state, ids) do
    base_query = state.query || from(s in state.schema)

    # Assume the schema has an :id field, but this could be configurable
    from(q in base_query, where: q.id in ^ids)
  end
end
