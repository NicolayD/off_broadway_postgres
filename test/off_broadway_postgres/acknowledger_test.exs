defmodule OffBroadwayPostgres.AcknowledgerTest do
  # ack/3 runs in the test process, so no shared sandbox mode is needed.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Ecto.Adapters.SQL.Sandbox
  alias OffBroadwayPostgres.{Acknowledger, Queue, TestRepo}
  alias OffBroadwayPostgres.TestSchemas.Event

  setup do
    :ok = Sandbox.checkout(TestRepo)
    attach_telemetry()
  end

  test "success marks rows processed and releases the lease" do
    key = store()
    [a, b] = [claimed_event!(), claimed_event!()]

    assert :ok = Acknowledger.ack(key, [message(key, a), message(key, b)], [])

    for event <- [a, b] do
      assert %Event{processed_at: %DateTime{}, locked_at: nil} = reload(event)
    end

    assert_receive {[:off_broadway_postgres, :ack, :stop], %{duration: _},
                    %{action: :success, operation: :update_all, count: 2, rows: 2}}
  end

  test "failure with :expire leaves the row leased and runs no query" do
    key = store(on_failure: :expire)
    event = claimed_event!()

    assert :ok = Acknowledger.ack(key, [], [message(key, event)])

    assert reload(event) == event
    refute_received {[:off_broadway_postgres, :ack, :start], _, _}
  end

  test "failure with an update action applies it" do
    key = store(on_failure: {:update, set: [type: "failed"]})
    event = claimed_event!()

    assert :ok = Acknowledger.ack(key, [], [message(key, event)])

    assert %Event{type: "failed", processed_at: nil, locked_at: nil} = reload(event)
  end

  test "delete mode removes acked rows" do
    key = store(on_success: :delete)
    event = claimed_event!()

    assert :ok = Acknowledger.ack(key, [message(key, event)], [])

    assert TestRepo.get(Event, event.id) == nil
  end

  test "handles successes and failures in one call" do
    key = store(on_failure: {:update, set: [type: "failed"]})
    [ok, failed] = [claimed_event!(), claimed_event!()]

    assert :ok = Acknowledger.ack(key, [message(key, ok)], [message(key, failed)])

    assert %Event{processed_at: %DateTime{}} = reload(ok)
    assert %Event{type: "failed", processed_at: nil} = reload(failed)

    assert_receive {[:off_broadway_postgres, :ack, :stop], _, %{action: :success}}
    assert_receive {[:off_broadway_postgres, :ack, :stop], _, %{action: :failure}}
  end

  # A failed query aborts the sandbox transaction, so nothing can be queried
  # after it in this test.
  test "a database error is reported, not raised" do
    key = store(prefix: "missing")
    event = claimed_event!()

    log =
      capture_log(fn ->
        assert :ok = Acknowledger.ack(key, [message(key, event)], [])
      end)

    assert log =~ "failed to ack 1 OffBroadwayPostgres.TestSchemas.Event row(s) (success)"
    assert log =~ ~s|relation "missing.events" does not exist|

    assert_receive {[:off_broadway_postgres, :ack, :exception], %{duration: _},
                    %{action: :success, kind: :error, reason: %Postgrex.Error{}}}
  end

  @doc false
  # Telemetry handlers are global, and these tests run async. Handlers run
  # in the process that emits the event, which here is the test process
  # itself, so only forward events emitted by the test that attached.
  def forward(event, measurements, metadata, test_pid) do
    if self() == test_pid, do: send(test_pid, {event, measurements, metadata})
  end

  defp attach_telemetry do
    id = make_ref()
    events = for name <- [:start, :stop, :exception], do: [:off_broadway_postgres, :ack, name]
    :ok = :telemetry.attach_many(id, events, &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp store(opts \\ []) do
    queue = Queue.new(Keyword.merge([repo: TestRepo, schema: Event], opts))
    key = Acknowledger.store(make_ref(), TestRepo, queue)
    on_exit(fn -> :persistent_term.erase(key) end)
    key
  end

  defp claimed_event! do
    TestRepo.insert!(%Event{type: "charge", payload: %{}, locked_at: DateTime.utc_now()})
  end

  defp message(key, event) do
    %Broadway.Message{data: event, acknowledger: {Acknowledger, key, event.id}}
  end

  defp reload(event), do: TestRepo.get!(Event, event.id)
end
